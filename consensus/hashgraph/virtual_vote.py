import hashlib
from collections import Counter
from statistics import median


def strongly_sees(dag, a, b, total_creators=None):
    return dag.strongly_sees(a, b)


class Consensus:
    def __init__(self, dag, coin_period=3):
        if coin_period < 3:
            raise ValueError('periodo de moneda mínimo: tres')
        self.dag, self.coin_period = dag, coin_period
        self.votes, self.fame, self.received, self.timestamps = {}, {}, {}, {}
        self.decided_round = -1
        self.order = []

    def update(self):
        dag = self.dag
        witnesses = sorted((w for ws in dag.witnesses.values() for w in ws), key=lambda w: (dag.rounds[w], w))
        # Los votos se deducen del pasado causal de cada witness.
        for candidate in witnesses:
            if candidate in self.fame:
                continue
            rnd = dag.rounds[candidate]
            for voter in witnesses:
                distance = dag.rounds[voter] - rnd
                key = (voter, candidate)
                if distance < 1:
                    continue
                if distance == 1:
                    self.votes[key] = dag.sees(voter, candidate)
                    continue
                previous = [w for w in dag.witnesses[dag.rounds[voter] - 1] if dag.strongly_sees(voter, w)]
                counts = Counter()
                creators = set()
                for w in sorted(previous):
                    creator = dag.events[w]['creator']
                    if creator not in creators and (w, candidate) in self.votes:
                        counts[self.votes[w, candidate]] += 1
                        creators.add(creator)
                if len(creators) < dag.quorum:
                    continue
                vote = counts[True] >= counts[False]
                majority = counts[vote]
                if distance % self.coin_period:
                    self.votes[key] = vote
                    if majority >= dag.quorum:
                        self.fame[candidate] = vote
                        break
                else:
                    # Moneda determinista pública: no ofrece vivacidad aBFT demostrada.
                    coin = int(hashlib.sha256((candidate + voter).encode()).hexdigest()[-1], 16) & 1
                    self.votes[key] = vote if majority >= dag.quorum else bool(coin)
        self._finalize()
        return self.order

    def _finalize(self):
        dag = self.dag
        rnd = self.decided_round + 1
        while dag.witnesses.get(rnd) and all(w in self.fame for w in dag.witnesses[rnd]):
            famous = [w for w in dag.witnesses[rnd] if self.fame[w]]
            counts = Counter(dag.events[w]['creator'] for w in famous)
            famous = sorted(w for w in famous if counts[dag.events[w]['creator']] == 1)
            if len(famous) < dag.quorum:
                break
            common = set.intersection(*(dag.ancestors[w] for w in famous))
            batch = []
            for eid in common - self.received.keys():
                times = []
                for witness in famous:
                    first = witness
                    while dag.events[first]['self_parent'] and eid in dag.ancestors[dag.events[first]['self_parent']]:
                        first = dag.events[first]['self_parent']
                    times.append(dag.events[first]['timestamp'])
                self.received[eid], self.timestamps[eid] = rnd, median(times)
                batch.append(eid)
            # El hash solo desempata eventos que ya tienen decisión de consenso.
            pending = set(batch)
            while pending:
                ready = [e for e in pending if not any(p in pending for p in
                         (dag.events[e]['self_parent'], dag.events[e]['other_parent']))]
                if not ready:
                    raise ValueError('ciclo durante la finalización')
                event = min(ready, key=lambda e: (self.timestamps[e], e))
                self.order.append(event)
                pending.remove(event)
            self.decided_round = rnd
            rnd += 1


def compute_famous_witnesses(dag):
    consensus = Consensus(dag)
    consensus.update()
    return consensus.fame


def total_order(dag):
    consensus = Consensus(dag)
    return consensus.update()


def verify_order(dag, order):
    positions = {eid: i for i, eid in enumerate(order)}
    for eid in order:
        for parent in (dag.events[eid]['self_parent'], dag.events[eid]['other_parent']):
            if parent and (parent not in positions or positions[parent] >= positions[eid]):
                return False, 'causalidad violada'
    return True, 'ok'
