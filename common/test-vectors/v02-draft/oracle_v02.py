#!/usr/bin/env python3
"""Oráculo independiente del borrador de protocolo SENTINEL-D v0.2.

Reimplementa en Python (solo biblioteca estándar) las reglas de
common/PROTOCOL-V02-DRAFT.md y comprueba cada archivo .tsv de esta carpeta:

  * percent-valid / percent-invalid   (percent-encoding canónico y estricto)
  * envelope-valid / envelope-invalid (cuerpos y tramas; códigos de error y rid)
  * event-valid / event-invalid       (forma canónica y SHA-256 con dominio)
  * correlation                       (aceptación de una respuesta para una petición)

No importa código Java ni módulos del repositorio: es una segunda implementación,
escrita por separado, para detectar diferencias de interpretación entre lenguajes.
No demuestra que los nodos Python o Go del equipo implementen v0.2.

Uso:
    python3 common/test-vectors/v02-draft/oracle_v02.py [carpeta]
Salida: una línea por archivo y un resumen. Código 0 si todo coincide, 1 si no.
"""
import hashlib
import os
import sys

MAGIC = "SENTINEL/"
VERSION_TOKEN = "SENTINEL/0.2"
MAX_BODY = 65536
UNRESERVED = set(b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~")
UPPER_HEX = set("0123456789ABCDEF")
ANY_HEX = set("0123456789ABCDEFabcdef")
DIGITS = set("0123456789")
LOWER_HEX = set("0123456789abcdef")
U64_MAX = 9223372036854775807
TS_MAX = 253402300799999
EVENT_DOMAIN = "SENTINEL-EVENT/1\n"

ERROR_CODES = {"MALFORMED", "NON_CANONICAL", "UNSUPPORTED_VERSION", "DUPLICATE_FIELD", "UNKNOWN_TYPE",
               "UNKNOWN_FIELD", "MISSING_FIELD", "INVALID_FIELD", "UNEXPECTED_TYPE", "NOT_IMPLEMENTED",
               "TOO_LARGE", "INTERNAL"}


class ProtoError(Exception):
    def __init__(self, code, detail=""):
        super().__init__(code + ": " + detail)
        self.code = code


# ---------------------------------------------------------------- gramática básica

def is_key(k):
    if not 1 <= len(k) <= 32 or not ("a" <= k[0] <= "z"):
        return False
    return all(("a" <= c <= "z") or ("0" <= c <= "9") or c == "_" for c in k[1:])


def is_id(s):
    if not 1 <= len(s) <= 64:
        return False
    first = s[0]
    if not (first.isascii() and first.isalnum()):
        return False
    return all((c.isascii() and c.isalnum()) or c in "._-" for c in s[1:])


def is_name(s):
    if not 1 <= len(s) <= 32 or not ("a" <= s[0] <= "z"):
        return False
    return all(("a" <= c <= "z") or ("0" <= c <= "9") or c in "._-" for c in s[1:])


def parse_uint(s, lo, hi):
    """Entero decimal canónico (sin signo, sin ceros a la izquierda, solo ASCII) en [lo, hi], o None."""
    if not s or len(s) > 19 or any(c not in DIGITS for c in s):
        return None
    if len(s) > 1 and s[0] == "0":
        return None
    v = int(s)
    return v if lo <= v <= hi else None


def pct_encode(text):
    out = []
    for b in text.encode("utf-8", "strict"):
        out.append(chr(b) if b in UNRESERVED else "%%%02X" % b)
    return "".join(out)


def pct_decode(value):
    if value == "":
        raise ProtoError("MALFORMED", "valor vacío")
    buf = bytearray()
    i = 0
    n = len(value)
    while i < n:
        c = value[i]
        if c == "%":
            if i + 2 >= n:
                raise ProtoError("MALFORMED", "'%' incompleto")
            h1, h2 = value[i + 1], value[i + 2]
            if h1 not in ANY_HEX or h2 not in ANY_HEX:
                raise ProtoError("MALFORMED", "'%' seguido de no-hex")
            if h1 not in UPPER_HEX or h2 not in UPPER_HEX:
                raise ProtoError("NON_CANONICAL", "hex en minúscula")
            b = int(h1 + h2, 16)
            if b in UNRESERVED:
                raise ProtoError("NON_CANONICAL", "no reservado codificado")
            buf.append(b)
            i += 3
        elif ord(c) < 0x80 and ord(c) in UNRESERVED:
            buf.append(ord(c))
            i += 1
        else:
            raise ProtoError("MALFORMED", "carácter no permitido sin codificar")
    try:
        # El códec 'utf-8' de Python rechaza sobrelargas, surrogates y > U+10FFFF.
        return bytes(buf).decode("utf-8", "strict")
    except UnicodeDecodeError:
        raise ProtoError("MALFORMED", "UTF-8 inválido")


def tokenize(line):
    """Etapa A: tokens separados por exactamente un espacio; devuelve [(clave, valor_decodificado)]."""
    pairs = []
    if line == "":
        return pairs
    for token in line.split(" "):
        if token == "":
            raise ProtoError("MALFORMED", "token vacío")
        if "=" not in token:
            raise ProtoError("MALFORMED", "token sin '='")
        key, raw = token.split("=", 1)
        if not is_key(key):
            raise ProtoError("MALFORMED", "clave inválida")
        pairs.append((key, pct_decode(raw)))
    return pairs


def first_duplicate(pairs):
    seen = set()
    for k, _ in pairs:
        if k in seen:
            return k
        seen.add(k)
    return None


def join_canonical(d):
    return " ".join(k + "=" + pct_encode(d[k]) for k in sorted(d))


def utf8_len(s):
    return len(s.encode("utf-8", "surrogatepass"))


# ---------------------------------------------------------------- eventos

EVENT_KEYS = {"eid", "etype", "payload", "schema", "src", "ts"}
EVENT_REQUIRED = ["eid", "etype", "schema", "src", "ts"]


def decode_payload(line):
    if utf8_len(line) > 4096:
        raise ProtoError("INVALID_FIELD", "payload > 4096")
    try:
        pairs = tokenize(line)
    except ProtoError:
        raise ProtoError("INVALID_FIELD", "payload mal formado")
    if not pairs:
        raise ProtoError("INVALID_FIELD", "payload vacío")
    prev = None
    out = {}
    for k, v in pairs:
        if prev is not None and prev >= k:
            raise ProtoError("INVALID_FIELD", "payload no ascendente o repetido")
        prev = k
        out[k] = v
    if len(out) > 32:
        raise ProtoError("INVALID_FIELD", "payload > 32 entradas")
    for k, v in out.items():
        if utf8_len(v) > 1024:
            raise ProtoError("INVALID_FIELD", "valor de payload > 1024")
    return out


def event_canonical(eid, etype, payload, schema, src, ts):
    d = {"eid": eid, "etype": etype, "schema": str(schema), "src": src, "ts": str(ts)}
    if payload:
        d["payload"] = join_canonical(payload)
    return join_canonical(d)


def decode_event(text):
    if utf8_len(text) > 8192:
        raise ProtoError("INVALID_FIELD", "evento > 8192 bytes")
    pairs = tokenize(text)
    dup = first_duplicate(pairs)
    if dup:
        raise ProtoError("DUPLICATE_FIELD", dup)
    for a, b in zip(pairs, pairs[1:]):
        if a[0] >= b[0]:
            raise ProtoError("NON_CANONICAL", "claves no ascendentes")
    d = dict(pairs)
    for k in d:
        if k not in EVENT_KEYS:
            raise ProtoError("UNKNOWN_FIELD", k)
    for k in EVENT_REQUIRED:
        if k not in d:
            raise ProtoError("MISSING_FIELD", k)
    if not is_id(d["eid"]):
        raise ProtoError("INVALID_FIELD", "eid")
    if not is_name(d["etype"]):
        raise ProtoError("INVALID_FIELD", "etype")
    payload = decode_payload(d["payload"]) if "payload" in d else {}
    schema = parse_uint(d["schema"], 1, 1000)
    if schema is None or schema != 1:
        raise ProtoError("INVALID_FIELD", "schema")
    if not is_id(d["src"]):
        raise ProtoError("INVALID_FIELD", "src")
    ts = parse_uint(d["ts"], 0, TS_MAX)
    if ts is None:
        raise ProtoError("INVALID_FIELD", "ts")
    canon = event_canonical(d["eid"], d["etype"], payload, schema, d["src"], ts)
    if canon != text:
        raise ProtoError("NON_CANONICAL", "no canónico")
    return {"eid": d["eid"], "etype": d["etype"], "payload": payload, "schema": schema, "src": d["src"], "ts": ts}


def event_hash(canonical):
    return hashlib.sha256((EVENT_DOMAIN + canonical).encode("utf-8")).hexdigest()


# ---------------------------------------------------------------- mensajes

U = ("UINT", 0, U64_MAX)
SCHEMA = {
    "PING": {}, "GET_STATUS": {}, "GET_METRICS": {},
    "SUBMIT_EVENT": {"event": (True, "EVENT")},
    "GET_EVENTS": {"from": (True, U), "limit": (True, ("UINT", 1, 100))},
    "PONG": {},
    "STATUS": {"algo": (True, "ALGO"), "leader": (False, "ID"), "proto": (True, "PROTO"),
               "role": (True, "ROLE"), "term": (False, U), "uptime_ms": (True, U)},
    "METRICS": {k: (True, U) for k in ["accepted", "busy", "completed", "discarded", "open", "queued",
                                         "rejected_limit", "rejected_queue", "v1_requests", "v2_errors",
                                         "v2_requests"]},
    "ACK_PENDING": {"eid": (True, "ID"), "hash": (True, "SHA256")},
    "ACK_COMMITTED": {"eid": (True, "ID"), "hash": (True, "SHA256"), "index": (True, ("UINT", 1, U64_MAX))},
    "EVENTS": {"count": (True, ("UINT", 0, 100)), "events": (False, "EVENT_LIST"), "next": (True, U)},
    "NOT_LEADER": {"leader": (False, "ID"), "leader_addr": (False, "ADDR")},
    "ERROR": {"code": (True, "ERROR_CODE"), "msg": (False, "TEXT512")},
    "ERROR_BUSY": {"retry_after_ms": (False, ("UINT", 0, 600000))},
}
REQUESTS = {"PING", "GET_STATUS", "GET_METRICS", "SUBMIT_EVENT", "GET_EVENTS"}
ALLOWED = {
    "PING": {"PONG"}, "GET_STATUS": {"STATUS"}, "GET_METRICS": {"METRICS"},
    "SUBMIT_EVENT": {"ACK_PENDING", "ACK_COMMITTED", "NOT_LEADER"}, "GET_EVENTS": {"EVENTS"},
}


def valid_addr(v):
    if not 3 <= len(v) <= 255 or any(not (0x21 <= ord(c) <= 0x7E) for c in v):
        return False
    idx = v.rfind(":")
    return idx > 0 and parse_uint(v[idx + 1:], 1, 65535) is not None


def check_value(kind, v):
    if isinstance(kind, tuple):
        return parse_uint(v, kind[1], kind[2]) is not None
    if kind == "ID":
        return is_id(v)
    if kind == "SHA256":
        return len(v) == 64 and all(c in LOWER_HEX for c in v)
    if kind == "ERROR_CODE":
        return v in ERROR_CODES
    if kind == "TEXT512":
        return 1 <= utf8_len(v) <= 512
    if kind == "ADDR":
        return valid_addr(v)
    if kind == "ALGO":
        return v in {"none", "raft", "multipaxos", "pbft", "hashgraph"}
    if kind == "ROLE":
        return v in {"standalone", "follower", "candidate", "leader", "replica"}
    if kind == "PROTO":
        return v == "0.2"
    if kind == "EVENT":
        try:
            decode_event(v)
            return True
        except ProtoError:
            return False
    if kind == "EVENT_LIST":
        parts = v.split("\n")
        try:
            for p in parts:
                decode_event(p)
        except ProtoError:
            return False
        return len(parts) <= 100
    raise AssertionError(kind)


def is_version_token(tok):
    v = tok[len(MAGIC):]
    if len(v) > 16 or "." not in v:
        return False
    major, _, minor = v.partition(".")
    return major != "" and minor != "" and all(c in DIGITS for c in major) and all(c in DIGITS for c in minor)


def best_effort_rid(body):
    if not body.startswith(MAGIC):
        return None
    found = [t[4:] for t in body.split(" ") if t.startswith("rid=")]
    if len(found) != 1:
        return None
    return found[0] if is_id(found[0]) else None


def decode_message(body):
    """Devuelve (type, rid, sid, fields) o lanza ProtoError."""
    if utf8_len(body) > MAX_BODY:
        raise ProtoError("TOO_LARGE")
    version, sep, rest = body.partition(" ")
    if version != VERSION_TOKEN:
        if version.startswith(MAGIC) and is_version_token(version):
            raise ProtoError("UNSUPPORTED_VERSION")
        raise ProtoError("MALFORMED", "versión")
    if not sep:
        raise ProtoError("MALFORMED", "sin campos")
    if rest == "":
        raise ProtoError("MALFORMED", "espacio final")
    pairs = tokenize(rest)
    # Etapa B
    if first_duplicate(pairs):
        raise ProtoError("DUPLICATE_FIELD")
    if pairs[0][0] != "type":
        raise ProtoError("MALFORMED", "type no es el primero")
    i = 1
    if i < len(pairs) and pairs[i][0] == "rid":
        i += 1
    if i < len(pairs) and pairs[i][0] == "sid":
        i += 1
    prev = None
    for k, _ in pairs[i:]:
        if k in ("type", "rid", "sid"):
            raise ProtoError("NON_CANONICAL", "cabecera fuera de lugar")
        if prev is not None and prev > k:
            raise ProtoError("NON_CANONICAL", "no ascendente")
        prev = k
    # Etapa C
    d = dict(pairs)
    mtype = d.pop("type")
    if mtype not in SCHEMA:
        raise ProtoError("UNKNOWN_TYPE")
    rid = d.pop("rid", None)
    sid = d.pop("sid", None)
    if rid is None and mtype != "ERROR":
        raise ProtoError("MISSING_FIELD", "rid")
    if sid is None:
        raise ProtoError("MISSING_FIELD", "sid")
    if rid is not None and not is_id(rid):
        raise ProtoError("INVALID_FIELD", "rid")
    if not is_id(sid):
        raise ProtoError("INVALID_FIELD", "sid")
    spec = SCHEMA[mtype]
    for k in sorted(d):
        if k not in spec and not k.startswith("x_"):
            raise ProtoError("UNKNOWN_FIELD", k)
    for k in sorted(spec):
        if spec[k][0] and k not in d:
            raise ProtoError("MISSING_FIELD", k)
    for k in sorted(d):
        if k in spec and not check_value(spec[k][1], d[k]):
            raise ProtoError("INVALID_FIELD", k)
    if mtype == "EVENTS":
        actual = len(d["events"].split("\n")) if "events" in d else 0
        if int(d["count"]) != actual:
            raise ProtoError("INVALID_FIELD", "count")
    return mtype, rid, sid, d


def encode_message(mtype, rid, sid, fields):
    parts = [VERSION_TOKEN, "type=" + mtype]
    if rid is not None:
        parts.append("rid=" + rid)
    parts.append("sid=" + sid)
    parts += [k + "=" + pct_encode(fields[k]) for k in sorted(fields)]
    return " ".join(parts)


def frame(body):
    data = body.encode("utf-8")
    return len(data).to_bytes(4, "big") + data


def correlate(request_body, response_body):
    rtype, rrid, _, _ = decode_message(request_body)
    if not response_body.startswith(MAGIC):
        return "PEER_V1_ONLY" if response_body == "ERROR UNKNOWN_COMMAND" else "NOT_V2"
    try:
        t, rid, _, _ = decode_message(response_body)
    except ProtoError:
        return "INVALID"
    if rid != rrid:
        return "RID_MISMATCH"
    if t not in ALLOWED[rtype] | {"ERROR", "ERROR_BUSY"}:
        return "TYPE_NOT_ALLOWED"
    return "OK"


# ---------------------------------------------------------------- lectura de vectores

def rows(path):
    with open(path, "r", encoding="utf-8", newline="") as f:
        for line in f:
            line = line.rstrip("\n").rstrip("\r")
            if line == "" or line.startswith("#"):
                continue
            yield line.split("\t")


def unhex(h):
    return "" if h == "-" else bytes.fromhex(h).decode("utf-8")


def fields_col(col):
    if col == "-":
        return {}
    out = {}
    for item in col.split(","):
        k, h = item.split(":", 1)
        out[k] = unhex(h)
    return out


def expect_error(fn, code):
    try:
        fn()
    except ProtoError as e:
        return e.code == code, "obtuvo " + e.code
    return False, "no hubo error"


def check_file(name, path):
    fails = []
    n = 0
    for r in rows(path):
        n += 1
        rid = r[0]
        try:
            if name == "percent-valid.tsv":
                text = unhex(r[1])
                if pct_encode(text) != r[2]:
                    fails.append((rid, "codificación distinta: " + pct_encode(text)))
                elif pct_decode(r[2]) != text:
                    fails.append((rid, "decodificación distinta"))
            elif name == "percent-invalid.tsv":
                ok, why = expect_error(lambda: pct_decode(unhex(r[1])), r[2])
                if not ok:
                    fails.append((rid, "esperado " + r[2] + ", " + why))
            elif name == "envelope-valid.tsv":
                body, frame_hex, mtype, mrid, sid, fcol = r[1], r[2], r[3], r[4], r[5], r[6]
                mrid = None if mrid == "-" else mrid
                fields = fields_col(fcol)
                got = decode_message(body)
                if got != (mtype, mrid, sid, fields):
                    fails.append((rid, "decodificación distinta"))
                elif encode_message(mtype, mrid, sid, fields) != body:
                    fails.append((rid, "codificación distinta"))
                elif frame(body).hex() != frame_hex:
                    fails.append((rid, "trama distinta"))
                elif utf8_len(body) > MAX_BODY:
                    fails.append((rid, "cuerpo > 65536"))
            elif name == "envelope-invalid.tsv":
                body = unhex(r[1])
                ok, why = expect_error(lambda: decode_message(body), r[2])
                exp_rid = None if r[3] == "-" else r[3]
                if not ok:
                    fails.append((rid, "esperado " + r[2] + ", " + why))
                elif best_effort_rid(body) != exp_rid:
                    fails.append((rid, "rid recuperable %r != %r" % (best_effort_rid(body), exp_rid)))
            elif name == "event-valid.tsv":
                canon, sha = r[1], r[2]
                ev = decode_event(canon)
                expected = {"eid": r[3], "src": r[4], "ts": int(r[5]), "etype": r[6], "schema": int(r[7]),
                            "payload": fields_col(r[8])}
                if ev != expected:
                    fails.append((rid, "campos distintos"))
                elif event_canonical(r[3], r[6], fields_col(r[8]), int(r[7]), r[4], int(r[5])) != canon:
                    fails.append((rid, "forma canónica distinta"))
                elif event_hash(canon) != sha:
                    fails.append((rid, "sha256 distinto: " + event_hash(canon)))
            elif name == "event-invalid.tsv":
                ok, why = expect_error(lambda: decode_event(unhex(r[1])), r[2])
                if not ok:
                    fails.append((rid, "esperado " + r[2] + ", " + why))
            elif name == "correlation.tsv":
                got = correlate(r[1], r[2])
                if got != r[3]:
                    fails.append((rid, "esperado " + r[3] + ", obtuvo " + got))
            else:
                raise AssertionError("archivo desconocido")
        except ProtoError as e:
            fails.append((rid, "error inesperado " + str(e)))
    return n, fails


FILES = ["percent-valid.tsv", "percent-invalid.tsv", "envelope-valid.tsv", "envelope-invalid.tsv",
         "event-valid.tsv", "event-invalid.tsv", "correlation.tsv"]


def main(argv):
    folder = argv[1] if len(argv) > 1 else os.path.dirname(os.path.abspath(__file__))
    total = 0
    failed = 0
    for name in FILES:
        path = os.path.join(folder, name)
        if not os.path.exists(path):
            print("FALTA %s" % name)
            failed += 1
            continue
        n, fails = check_file(name, path)
        total += n
        failed += len(fails)
        print("%-22s %3d casos, %d discrepancias" % (name, n, len(fails)))
        for rid, why in fails:
            print("    DISCREPANCIA %s: %s" % (rid, why))
    print("ORACULO v0.2: %d casos, %d discrepancias -> %s" % (total, failed, "OK" if failed == 0 else "FALLO"))
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv))
