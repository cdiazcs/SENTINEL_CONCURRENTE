from collections import defaultdict, deque


class DAG:
    def __init__(self):
        self.events: dict[str, dict] = {}
        self.children: dict[str, list[str]] = defaultdict(list)
        self.by_creator: dict[str, list[str]] = defaultdict(list)
        self.rounds: dict[str, int] = {}
        self.witnesses: dict[int, set[str]] = defaultdict(set)

    def add_event(self, ev: dict) -> bool:
        eid = ev["id"]
        if eid in self.events:
            return False
        self.events[eid] = ev
        self.by_creator[ev["creator"]].append(eid)
        for p in (ev.get("self_parent"), ev.get("other_parent")):
            if p and p in self.events:
                self.children[p].append(eid)
        self._assign_round(ev)
        return True

    def _ancestors(self, eid: str) -> set[str]:
        seen = set()
        dq = deque([eid])
        while dq:
            cur = dq.popleft()
            if cur in seen:
                continue
            seen.add(cur)
            ev = self.events.get(cur)
            if not ev:
                continue
            for p in (ev.get("self_parent"), ev.get("other_parent")):
                if p and p not in seen:
                    dq.append(p)
        return seen

    def sees(self, a: str, b: str) -> bool:
        """a ve a b si b es ancestro de a (o son el mismo)."""
        if a == b:
            return True
        return b in self._ancestors(a)

    def _assign_round(self, ev: dict):
        eid = ev["id"]
        creator = ev["creator"]

        # Ronda base: la del self_parent
        base_r = 0
        if ev.get("self_parent") and ev["self_parent"] in self.rounds:
            base_r = self.rounds[ev["self_parent"]]

        # Ver si el evento "strongly sees" witnesses de la ronda base
        # (al menos 2/3 de los creadores presentes en el DAG)
        creators = set(self.by_creator.keys())
        creators.add(creator)
        total = max(1, len(creators))
        needed = (2 * total) // 3 + 1 if total >= 3 else 2

        parents = [p for p in (ev.get("self_parent"), ev.get("other_parent")) if p]
        reached = set()
        if base_r in self.witnesses:
            for w in self.witnesses[base_r]:
                if w == eid:
                    continue
                for p in parents:
                    if p in self.events and (w == p or self.sees(p, w)):
                        reached.add(self.events[w]["creator"])
                        break

        r = base_r + 1 if len(reached) >= needed else base_r

        self.rounds[eid] = r
        ev["round"] = r
        creators_in_round = {self.events[w]["creator"] for w in self.witnesses[r]}
        if creator not in creators_in_round:
            self.witnesses[r].add(eid)

    def creators(self):
        return sorted(self.by_creator.keys())

    def last_event(self, creator: str):
        lst = self.by_creator.get(creator)
        return lst[-1] if lst else None

    def all_ids(self):
        return list(self.events.keys())