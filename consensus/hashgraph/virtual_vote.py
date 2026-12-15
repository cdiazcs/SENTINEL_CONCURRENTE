from collections import defaultdict


def strongly_sees(dag, a: str, b: str, total_creators: int) -> bool:
    """
    a strongly sees b si a ve a b y el camino pasa por al menos 2/3
    de los creadores (aproximación determinista sobre el DAG real).
    """
    if a == b:
        return True
    if not dag.sees(a, b):
        return False
    needed = (2 * total_creators) // 3 + 1 if total_creators >= 3 else 2
    anc = dag._ancestors(a)
    creators_seen = set()
    for x in anc:
        ev = dag.events.get(x)
        if not ev:
            continue
        if x == b or dag.sees(x, b):
            creators_seen.add(ev["creator"])
    if b in dag.events:
        creators_seen.add(dag.events[b]["creator"])
    return len(creators_seen) >= needed


def compute_famous_witnesses(dag):
    """
    Votación virtual determinista:
    Un witness w de ronda r es famoso si una supermayoría de witnesses
    de la ronda r+1 lo strongly sees.
    """
    total_creators = max(1, len(dag.creators()))
    needed = (2 * total_creators) // 3 + 1 if total_creators >= 3 else 2
    famous = {}
    rounds = sorted(dag.witnesses.keys())
    for r in rounds:
        next_witnesses = dag.witnesses.get(r + 1, set())
        for w in dag.witnesses[r]:
            votes = 0
            for nw in next_witnesses:
                if strongly_sees(dag, nw, w, total_creators):
                    votes += 1
            famous[w] = votes >= needed if next_witnesses else False
    return famous


def total_order(dag):
    """
    Orden total determinista que respeta causalidad:
    1. Por ronda ascendente.
    2. Dentro de cada ronda, orden topológico (padres antes que hijos)
       con desempate por (famoso primero, timestamp, id).
    """
    famous = compute_famous_witnesses(dag)
    ordered = []
    placed = set()
    by_round = defaultdict(list)
    for eid, ev in dag.events.items():
        by_round[ev.get("round", 0)].append(eid)

    for r in sorted(by_round.keys()):
        pending = set(by_round[r])
        while pending:
            ready = []
            for e in pending:
                ev = dag.events[e]
                ok = True
                for p in (ev.get("self_parent"), ev.get("other_parent")):
                    if p and p in dag.events and p not in placed:
                        ok = False
                        break
                if ok:
                    ready.append(e)
            if not ready:
                # Un DAG no debería tener ciclos; forzamos por timestamp/id
                ready = sorted(
                    pending,
                    key=lambda e: (dag.events[e].get("timestamp", 0), e),
                )
            ready.sort(
                key=lambda e: (
                    0 if famous.get(e, False) else 1,
                    dag.events[e].get("timestamp", 0),
                    e,
                )
            )
            e = ready[0]
            pending.remove(e)
            placed.add(e)
            ordered.append(e)

    for eid in sorted(dag.events.keys()):
        if eid not in placed:
            ordered.append(eid)
    return ordered


def verify_order(dag, order):
    """
    Verifica causalidad: si b es ancestro de a, b debe aparecer antes que a.
    """
    pos = {eid: i for i, eid in enumerate(order)}
    for eid, ev in dag.events.items():
        for p in (ev.get("self_parent"), ev.get("other_parent")):
            if p and p in pos:
                if pos[p] >= pos[eid]:
                    return False, f"causalidad violada: {p} debe ir antes que {eid}"
    return True, "ok"