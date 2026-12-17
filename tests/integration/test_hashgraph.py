import time
import unittest

from client.cluster_client import synthetic_event
from tests.integration.hashgraph_cluster import HashgraphCluster


class HashgraphProcesses(unittest.TestCase):
    def test_hg15_tcp_history_recovery_and_no_false_ack(self):
        cluster = HashgraphCluster()
        try:
            cluster.start()
            events = [synthetic_event('hg-integration', i) for i in range(12)]
            for i, event in enumerate(events):
                with cluster.client(cluster.members[i % 4]) as client:
                    response = client.submit_event(event, rid='rid-' + str(i))
                    self.assertEqual(response.type, 'ACK_PENDING')
            cluster.wait(lambda: all(int(cluster.status(m).get('x_events')) == 12 for m in cluster.members), 90)
            statuses = [cluster.status(m) for m in cluster.members]
            self.assertEqual(len({s.get('x_hash') for s in statuses}), 1)
            pages = []
            for m in cluster.members:
                with cluster.client(m) as client:
                    self.assertEqual(client.ping().type, 'PONG')
                    self.assertEqual(client.metrics().type, 'METRICS')
                    self.assertIsNone(client.status().get('leader'))
                    pages.append(client.get_events(0, 100).get('events'))
            self.assertEqual(len(set(pages)), 1)
            with cluster.client('h1') as client:
                self.assertEqual(client.submit_event(events[0], rid='rid-0').type, 'ACK_COMMITTED')
                self.assertEqual(client.submit_event(events[1], rid='rid-0').type, 'ERROR')
            cluster.stop('h4')
            event = synthetic_event('hg-integration', 12)
            with cluster.client('h1') as client:
                client.submit_event(event, rid='rid-12')
            cluster.wait(lambda: all(int(cluster.status(m).get('x_events')) == 13 for m in ['h1', 'h2', 'h3']), 90)
            cluster.start('h4')
            cluster.wait(lambda: int(cluster.status('h4').get('x_events')) == 13, 90)
            self.assertEqual(len({cluster.status(m).get('x_hash') for m in cluster.members}), 1)
            cluster.stop('h3')
            cluster.stop('h4')
            with cluster.client('h1') as client:
                client.submit_event(synthetic_event('hg-integration', 13), rid='rid-13')
            time.sleep(3)
            self.assertEqual(int(cluster.status('h1').get('x_events')), 13)
            cluster.start('h3')
            cluster.start('h4')
            cluster.wait(lambda: all(int(cluster.status(m).get('x_events')) == 14 for m in cluster.members), 90)
            previous_hash = cluster.status('h1').get('x_hash')
            for member in cluster.members:
                cluster.stop(member)
            cluster.start()
            self.assertEqual(len({cluster.status(m).get('x_hash') for m in cluster.members}), 1)
            self.assertEqual(cluster.status('h1').get('x_hash'), previous_hash)
            import subprocess
            from tests.integration import procs
            java = procs.java_bin()
            go = procs.go_build('./nodes/go/cmd/client', 'hashgraph-client')
            target = cluster.cluster.member('h1').addr()
            commands = []
            for language, binary, command in [('java', java, ['-cp', 'build/java', 'Client', target, 'submit-synthetic']),
                                               ('go', go, ['-target', target, 'submit-synthetic'])]:
                with self.subTest(language=language):
                    if not binary:
                        self.skipTest('cliente ' + language + ' no disponible: PENDING')
                    commands.append([binary, *command])
            for command in commands:
                reply = subprocess.run(command, capture_output=True, text=True, timeout=15)
                self.assertEqual(reply.returncode, 0, reply.stderr + reply.stdout)
                self.assertIn('ACK_PENDING', reply.stdout)
            cluster.wait(lambda: all(int(cluster.status(m).get('x_events')) == 14 + len(commands) for m in cluster.members), 90)
            self.assertEqual(len({cluster.status(m).get('x_hash') for m in cluster.members}), 1)
        finally:
            cluster.close()
