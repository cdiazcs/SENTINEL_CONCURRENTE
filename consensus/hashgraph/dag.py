from collections import defaultdict
from copy import deepcopy
from .event import verify_event


class ForkDetected(ValueError):
    pass


class DAG:
    def __init__(self, members=('h1', 'h2', 'h3', 'h4'), validator=None, max_pending=2048, allow_forks=False):
        self.members = tuple(members)
        if len(set(self.members)) != len(self.members) or len(self.members) < 4:
            raise ValueError('membresía fija de al menos cuatro nodos distintos')
        self.quorum = 2 * len(self.members) // 3 + 1
        self.validator = validator or verify_event
        self.max_pending, self.allow_forks = max_pending, allow_forks
        self.events, self.pending, self.rounds = {}, {}, {}
        self.children, self.by_creator, self.witnesses = defaultdict(list), defaultdict(list), defaultdict(set)
        self.ancestors, self.self_ancestors = {}, {}
        self.slots, self.forks = {}, set()
        self.rejected = set()
        self._strong = {}

    def add_event(self, event):
        ev = deepcopy(event)
        if not self.validator(ev) or ev['creator'] not in self.members:
            raise ValueError('evento inválido o creador no autorizado')
        eid = ev['id']
        if eid in self.events or eid in self.pending:
            return False
        if eid in (ev['self_parent'], ev['other_parent']):
            raise ValueError('ciclo')
        if len(self.pending) >= self.max_pending:
            raise ValueError('cola pendiente llena')
        self.pending[eid] = ev
        # Incorporamos hijos únicamente cuando sus padres están completos.
        progress = True
        while progress:
            progress = False
            for key, item in list(self.pending.items()):
                if all(p is None or p in self.events for p in (item['self_parent'], item['other_parent'])):
                    del self.pending[key]
                    try:
                        self._insert(item)
                    except ForkDetected:
                        raise
                    except ValueError:
                        self.rejected.add(key)
                        if key == eid:
                            raise
                    progress = True
        return eid in self.events

    def _insert(self, ev):
        eid, creator = ev['id'], ev['creator']
        sp, op = ev['self_parent'], ev['other_parent']
        if sp and self.events[sp]['creator'] != creator:
            raise ValueError('self-parent de otro creador')
        if op and self.events[op]['creator'] == creator:
            raise ValueError('other-parent del mismo creador')
        if any(ev['timestamp'] < self.events[p]['timestamp'] for p in (sp, op) if p):
            raise ValueError('timestamp anterior al padre')
        slot = (creator, sp)
        if slot in self.slots:
            if not self.allow_forks:
                raise ForkDetected('fork autenticado de ' + creator)
            self.forks.add(creator)
        self.slots[slot] = eid
        self.events[eid] = ev
        self.by_creator[creator].append(eid)
        anc = {eid}
        for parent in (sp, op):
            if parent:
                anc.update(self.ancestors[parent])
                self.children[parent].append(eid)
        self.ancestors[eid] = anc
        self.self_ancestors[eid] = {eid} | (self.self_ancestors[sp] if sp else set())
        base = max((self.rounds[p] for p in (sp, op) if p), default=0)
        creators = {self.events[w]['creator'] for w in self.witnesses[base] if self.strongly_sees(eid, w)}
        rnd = base + (len(creators) >= self.quorum)
        self.rounds[eid] = rnd
        if sp is None or rnd > self.rounds[sp]:
            self.witnesses[rnd].add(eid)

    def _ancestors(self, eid):
        return self.ancestors.get(eid, set())

    def sees(self, a, b):
        if b not in self._ancestors(a):
            return False
        creator = self.events[b]['creator']
        if creator not in self.forks:
            return True
        branch = [x for x in self._ancestors(a) if self.events[x]['creator'] == creator]
        return all(x in self.self_ancestors[y] or y in self.self_ancestors[x] for x in branch for y in branch)

    def strongly_sees(self, a, b):
        key = (a, b)
        if key not in self._strong:
            creators = {self.events[x]['creator'] for x in self._ancestors(a)
                        if self.sees(a, x) and self.sees(x, b)} if self.sees(a, b) else set()
            self._strong[key] = len(creators) >= self.quorum
        return self._strong[key]

    def creators(self):
        return list(self.members)

    def last_event(self, creator):
        events = self.by_creator.get(creator, [])
        return max(events, key=lambda e: (len(self.self_ancestors[e]), e)) if events else None

    def all_ids(self):
        return list(self.events)
