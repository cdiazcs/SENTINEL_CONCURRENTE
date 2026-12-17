"""Lector de la configuración de despliegue común (config/*.conf). Solo biblioteca estándar.

Formato (idéntico en Python, Java y Go; ver docs/integration/FASE-I-INTEROPERABILIDAD.md):
  * UTF-8, una entrada por línea: `clave = valor`; se separa en el PRIMER '=' y se recortan espacios.
  * Líneas vacías o que empiezan por '#' se ignoran. Sin comillas, escapes ni líneas múltiples.
  * Clave repetida, clave desconocida o valor inválido -> error (evita erratas silenciosas).

Uso:  python -m nodes.python.config dump config/cluster.example.conf
      python -m nodes.python.config dump-local config/local.example.conf
"""
import os
import sys

if __package__ in (None, ""):
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    from nodes.python import protocol_v02 as p
else:
    from . import protocol_v02 as p

ALGOS = ("none", "raft", "multipaxos", "pbft", "hashgraph")
LANGS = ("python", "java", "go")
TIMEOUT_DEFAULTS = {"connect": 3000, "read": 10000, "request": 5000, "heartbeat": 150,
                    "election_min": 600, "election_max": 1200}
_NODE_FIELDS = ("host", "port", "lang", "data_dir")


class ConfigError(Exception):
    pass


def parse_lines(text, origin="<texto>"):
    """Devuelve dict clave->valor en el orden del archivo; ConfigError ante sintaxis inválida."""
    out = {}
    for n, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if line == "" or line.startswith("#"):
            continue
        eq = line.find("=")
        if eq <= 0:
            raise ConfigError("%s:%d: se esperaba 'clave = valor'" % (origin, n))
        key = line[:eq].strip()
        value = line[eq + 1:].strip()
        if not key or any(not (c.islower() or c.isdigit() or c in "._-") or not c.isascii() for c in key):
            raise ConfigError("%s:%d: clave inválida: %r" % (origin, n, key))
        if value == "":
            raise ConfigError("%s:%d: valor vacío para %s" % (origin, n, key))
        if key in out:
            raise ConfigError("%s:%d: clave repetida: %s" % (origin, n, key))
        out[key] = value
    return out


def _read(path):
    with open(path, "r", encoding="utf-8-sig") as f:
        return f.read()


def _port(value, where):
    v = p.parse_unsigned(value, 1, 65535)
    if v is None:
        raise ConfigError("%s: puerto inválido: %r" % (where, value))
    return v


class Member:
    __slots__ = ("id", "host", "port", "lang", "data_dir")

    def __init__(self, mid, host, port, lang, data_dir):
        self.id, self.host, self.port, self.lang, self.data_dir = mid, host, port, lang, data_dir

    def addr(self):
        return "%s:%d" % (self.host, self.port)


class ClusterConfig:
    def __init__(self, name, algo, members, timeouts):
        self.name = name
        self.algo = algo
        self.members = members
        self.timeouts = timeouts

    def member(self, mid):
        for m in self.members:
            if m.id == mid:
                return m
        raise ConfigError("nodo no definido en el clúster: " + mid)

    def timeout_ms(self, name):
        return self.timeouts[name]

    def dump(self):
        """Forma canónica para comparar los lectores de Python, Java y Go línea a línea."""
        lines = ["cluster.name=" + self.name, "cluster.algo=" + self.algo]
        for m in self.members:
            lines.append("member=%s host=%s port=%d lang=%s data_dir=%s" % (m.id, m.host, m.port, m.lang, m.data_dir))
        for k in sorted(self.timeouts):
            lines.append("timeout.%s_ms=%d" % (k, self.timeouts[k]))
        return "\n".join(lines)


def parse_cluster(text, origin="<texto>"):
    kv = parse_lines(text, origin)
    name = kv.pop("cluster.name", None)
    algo = kv.pop("cluster.algo", None)
    members_raw = kv.pop("cluster.members", None)
    if name is None or algo is None or members_raw is None:
        raise ConfigError(origin + ": faltan cluster.name, cluster.algo o cluster.members")
    if not p.is_id(name):
        raise ConfigError(origin + ": cluster.name inválido: " + name)
    if algo not in ALGOS:
        raise ConfigError(origin + ": cluster.algo debe ser uno de " + ", ".join(ALGOS))
    ids = [s.strip() for s in members_raw.split(",")]
    if not ids or any(not p.is_id(i) for i in ids) or len(set(ids)) != len(ids):
        raise ConfigError(origin + ": cluster.members debe ser una lista de ids distintos")
    timeouts = dict(TIMEOUT_DEFAULTS)
    for t in TIMEOUT_DEFAULTS:
        key = "timeout.%s_ms" % t
        if key in kv:
            v = p.parse_unsigned(kv.pop(key), 1, 600000)
            if v is None:
                raise ConfigError("%s: %s debe ser un entero 1..600000" % (origin, key))
            timeouts[t] = v
    if timeouts["election_min"] > timeouts["election_max"]:
        raise ConfigError(origin + ": timeout.election_min_ms > timeout.election_max_ms")
    members = []
    seen_addr = set()
    for mid in ids:
        vals = {}
        for f in _NODE_FIELDS:
            key = "node.%s.%s" % (mid, f)
            if key not in kv:
                raise ConfigError("%s: falta %s" % (origin, key))
            vals[f] = kv.pop(key)
        if vals["lang"] not in LANGS:
            raise ConfigError("%s: node.%s.lang debe ser uno de %s" % (origin, mid, ", ".join(LANGS)))
        port = _port(vals["port"], "%s: node.%s.port" % (origin, mid))
        if (vals["host"], port) in seen_addr:
            raise ConfigError("%s: dirección repetida %s:%d" % (origin, vals["host"], port))
        seen_addr.add((vals["host"], port))
        members.append(Member(mid, vals["host"], port, vals["lang"], vals["data_dir"]))
    if kv:
        raise ConfigError("%s: claves desconocidas: %s" % (origin, ", ".join(sorted(kv))))
    return ClusterConfig(name, algo, members, timeouts)


class LocalConfig:
    def __init__(self, node_id, cluster, cluster_file, bind_host):
        self.node_id = node_id
        self.cluster = cluster
        self.cluster_file = cluster_file
        self.bind_host = bind_host

    def node(self):
        return self.cluster.member(self.node_id)

    def dump(self):
        me = self.node()
        lines = ["local.node_id=" + self.node_id, "local.bind_host=" + (self.bind_host or me.host),
                 "local.listen=%s:%d" % (self.bind_host or me.host, me.port)]
        return "\n".join(lines) + "\n" + self.cluster.dump()


def load_cluster(path):
    return parse_cluster(_read(path), path)


def load_local(path):
    kv = parse_lines(_read(path), path)
    node_id = kv.pop("local.node_id", None)
    cluster_file = kv.pop("local.cluster_file", None)
    bind_host = kv.pop("local.bind_host", None)
    if node_id is None or cluster_file is None:
        raise ConfigError(path + ": faltan local.node_id o local.cluster_file")
    if kv:
        raise ConfigError("%s: claves desconocidas: %s" % (path, ", ".join(sorted(kv))))
    resolved = cluster_file if os.path.isabs(cluster_file) else os.path.join(os.path.dirname(path), cluster_file)
    cluster = load_cluster(resolved)
    cluster.member(node_id)
    return LocalConfig(node_id, cluster, resolved, bind_host)


def main(argv):
    if len(argv) != 3 or argv[1] not in ("dump", "dump-local"):
        print("Uso: python -m nodes.python.config dump|dump-local <archivo>", file=sys.stderr)
        return 2
    try:
        cfg = load_cluster(argv[2]) if argv[1] == "dump" else load_local(argv[2])
    except (ConfigError, OSError) as e:
        print("ERROR " + str(e), file=sys.stderr)
        return 1
    print(cfg.dump())
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
