import copy
import random
import tempfile
import unittest

from consensus.hashgraph.dag import DAG, ForkDetected
from consensus.hashgraph.event import make_event, compute_event_id, verify_event
from consensus.hashgraph.identity import Identity, initialize_keys
from consensus.hashgraph.storage import Store
from consensus.hashgraph.virtual_vote import Consensus, total_order, verify_order


def graph(count=160, seed=42):
    dag = DAG()
    rng = random.Random(seed)
    for i in range(count):
        creator = rng.choice(dag.members)
        other = rng.choice([m for m in dag.members if m != creator])
        dag.add_event(make_event(creator, dag.last_event(creator), dag.last_event(other), i + 1))
    return dag


class HashgraphTest(unittest.TestCase):
    def test_hg02_canonical_hash(self):
        ev = make_event('h1', None, None, 1, {'b': 1, 'a': 2})
        self.assertEqual(ev['id'], make_event('h1', None, None, 1, {'a': 2, 'b': 1})['id'])
        ev['payload']['a'] = 3
        self.assertFalse(verify_event(ev))

    def test_hg03_invalid_size_timestamp_and_creator(self):
        dag = DAG()
        for ev in [make_event('foreign', None, None, 1), make_event('h1', None, None, 1, {'x': 'a' * 13000})]:
            with self.assertRaises(ValueError):
                dag.add_event(ev)
        ev = make_event('h1', None, None, 1)
        ev['timestamp'] = float('nan')
        self.assertFalse(verify_event(ev))

    def test_hg04_missing_parent_duplicate(self):
        a = make_event('h1', None, None, 1)
        b = make_event('h2', None, a['id'], 2)
        dag = DAG()
        self.assertFalse(dag.add_event(b))
        self.assertEqual(len(dag.pending), 1)
        dag.add_event(a)
        self.assertEqual(len(dag.events), 2)
        self.assertFalse(dag.add_event(a))
        self.assertFalse(dag.pending)

    def test_hg05_parent_creator_and_causality(self):
        a = make_event('h1', None, None, 2)
        for b in [make_event('h2', a['id'], None, 3), make_event('h1', None, a['id'], 3),
                  make_event('h2', None, a['id'], 1)]:
            dag = DAG()
            dag.add_event(a)
            with self.assertRaises(ValueError):
                dag.add_event(b)

    def test_hg06_forks_fail_closed(self):
        dag = DAG()
        dag.add_event(make_event('h1', None, None, 1))
        with self.assertRaises(ForkDetected):
            dag.add_event(make_event('h1', None, None, 2))

    def test_hg07_see_and_distinct_creators(self):
        dag = DAG()
        a = make_event('h1', None, None, 1)
        dag.add_event(a)
        previous = a['id']
        for i in range(10):
            ev = make_event('h1', previous, None, i + 2)
            dag.add_event(ev)
            previous = ev['id']
        self.assertTrue(dag.sees(previous, a['id']))
        self.assertFalse(dag.strongly_sees(previous, a['id']))
        self.assertFalse(dag.strongly_sees(a['id'], a['id']))

    def test_hg08_strong_see_and_rounds(self):
        dag = graph()
        self.assertGreater(max(dag.rounds.values()), 5)
        for eid, rnd in dag.rounds.items():
            ev = dag.events[eid]
            if ev['self_parent']:
                self.assertGreaterEqual(rnd, dag.rounds[ev['self_parent']])
            self.assertEqual(eid in dag.witnesses[rnd], ev['self_parent'] is None or rnd > dag.rounds[ev['self_parent']])

    def test_hg09_virtual_voting_and_finality(self):
        dag = graph()
        consensus = Consensus(dag)
        consensus.update()
        self.assertGreater(len(consensus.order), 60)
        self.assertGreater(sum(consensus.fame.values()), 4)
        self.assertTrue(verify_order(dag, consensus.order)[0])
        self.assertEqual(set(consensus.received), set(consensus.timestamps))
        self.assertLess(len(consensus.order), len(dag.events))

    def test_hg10_random_arrival_and_stable_prefix(self):
        for seed in range(8):
            original = graph(180, seed)
            events = list(original.events.values())
            random.Random(seed + 100).shuffle(events)
            other = DAG()
            consensus = Consensus(other)
            for event in events:
                prefix = list(consensus.order)
                other.add_event(event)
                consensus.update()
                self.assertEqual(consensus.order[:len(prefix)], prefix)
            self.assertEqual(original.rounds, other.rounds)
            self.assertEqual(total_order(original), consensus.order)

    def test_hg11_no_supermajority_no_confirmation(self):
        dag = DAG()
        for i in range(40):
            creator, other = ('h1', 'h2') if i % 2 else ('h2', 'h1')
            dag.add_event(make_event(creator, dag.last_event(creator), dag.last_event(other), i + 1))
        self.assertEqual(total_order(dag), [])

    def test_hg12_pending_bound(self):
        dag = DAG(max_pending=1)
        dag.add_event(make_event('h1', '1' * 64, None, 1))
        with self.assertRaises(ValueError):
            dag.add_event(make_event('h2', '2' * 64, None, 2))

    def test_hg13_signatures_and_cluster_binding(self):
        with tempfile.TemporaryDirectory() as folder:
            initialize_keys(folder, ['h1', 'h2', 'h3', 'h4'])
            identities = [Identity(folder, m, ['h1', 'h2', 'h3', 'h4'], 'test') for m in ['h1', 'h2']]
            ev = identities[0].sign(make_event('h1', None, None, 1))
            self.assertTrue(identities[1].verify(ev))
            altered = dict(ev, signature='A' * 88)
            self.assertFalse(identities[1].verify(altered))
            self.assertFalse(Identity(folder, 'h2', ['h1', 'h2', 'h3', 'h4'], 'foreign').verify(ev))

    def test_hg14_storage_integrity_and_lock(self):
        with tempfile.TemporaryDirectory() as folder:
            store = Store(folder, 'h1')
            ev = make_event('h1', None, None, 1)
            store.event(ev)
            store.finalize([ev['id']])
            with self.assertRaises(ValueError):
                Store(folder, 'h1')
            store.close()
            store = Store(folder, 'h1')
            self.assertEqual(store.values('events'), [ev])
            self.assertEqual(store.decisions(), [ev['id']])
            with self.assertRaises(ValueError):
                store.finalize([])
            with store.db:
                store.db.execute("UPDATE events SET body='{}'")
            with self.assertRaises(ValueError):
                store.values('events')
            store.close()
