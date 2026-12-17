import random
import unittest

from consensus.hashgraph.event import make_event
from consensus.hashgraph.dag import DAG
from consensus.hashgraph.virtual_vote import total_order


def shuffled_dag_events():
    rng = random.Random(12)
    events, heads = [], {}
    for i in range(80):
        creator = rng.choice('abcd')
        other = rng.choice([c for c in 'abcd' if c != creator])
        event = make_event(creator, heads.get(creator), heads.get(other), i + 1)
        heads[creator] = event['id']
        events.append(event)
    return events


class ArrivalRegression(unittest.TestCase):
    def test_hg01_same_dag_different_arrival(self):
        # HG-01: reproduce las once rondas divergentes del motor anterior.
        dags = []
        for seed in (0, 1):
            events = shuffled_dag_events()
            random.Random(seed).shuffle(events)
            dag = DAG(members=tuple('abcd'))
            for event in events:
                dag.add_event(event)
            dags.append(dag)
        self.assertEqual(dags[0].rounds, dags[1].rounds)
        self.assertEqual(total_order(dags[0]), total_order(dags[1]))
