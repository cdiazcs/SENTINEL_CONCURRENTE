import hashlib
import json
import math

FIELDS = ('creator', 'self_parent', 'other_parent', 'timestamp', 'payload')


def canonical_event(ev):
    base = {k: ev[k] for k in FIELDS}
    return b'SENTINEL-HASHGRAPH/1\n' + json.dumps(base, sort_keys=True, separators=(',', ':'),
                                                ensure_ascii=False, allow_nan=False).encode('utf-8')


def compute_event_id(ev):
    return hashlib.sha256(canonical_event(ev)).hexdigest()


def make_event(creator, self_parent, other_parent, timestamp, payload=None):
    ev = dict(creator=creator, self_parent=self_parent, other_parent=other_parent,
              timestamp=round(float(timestamp), 6), payload=payload or {})
    ev['id'] = compute_event_id(ev)
    return ev


def verify_event(ev):
    try:
        if set(ev) - set(FIELDS) - {'id', 'signature'}:
            return False
        if not isinstance(ev['creator'], str) or not isinstance(ev['payload'], dict):
            return False
        if not isinstance(ev['timestamp'], (float, int)) or not math.isfinite(ev['timestamp']) or ev['timestamp'] < 0:
            return False
        if any(p is not None and (not isinstance(p, str) or len(p) != 64 or any(c not in '0123456789abcdef' for c in p))
               for p in (ev['self_parent'], ev['other_parent'])):
            return False
        return len(canonical_event(ev)) <= 12000 and ev['id'] == compute_event_id(ev)
    except (KeyError, TypeError, ValueError, UnicodeError, OverflowError):
        return False
