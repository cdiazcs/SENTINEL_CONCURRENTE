import argparse
import csv
import json
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path

from client.cluster_client import synthetic_event
from tests.integration.hashgraph_cluster import HashgraphCluster


def run(count, clients=8):
    run_id = 'hg-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')
    root = Path('build/benchmarks') / run_id
    cluster = HashgraphCluster(root)
    started, finished, errors = {}, {}, []
    begin = time.monotonic()
    status = 'TIMEOUT'
    try:
        cluster.start()
        begin = time.monotonic()
        def send(i):
            ev = synthetic_event(run_id, i)
            started[ev.eid] = time.monotonic()
            try:
                with cluster.client(cluster.members[i % 4]) as client:
                    response = client.submit_event(ev, rid=f'{run_id}-rid-{i}')
                    if response.type not in ('ACK_PENDING', 'ACK_COMMITTED'):
                        errors.append(response.type)
            except Exception as error:
                errors.append(str(error))
        with ThreadPoolExecutor(max_workers=clients) as pool:
            list(pool.map(send, range(count)))
        while time.monotonic() - begin < 600:
            with cluster.client('h1') as client:
                cursor = 0
                while True:
                    page = client.get_events(cursor, 100)
                    from nodes.python.protocol_v02 import decode_event_list
                    for ev in decode_event_list(page.get('events')) if page.get('events') else []:
                        finished.setdefault(ev.eid, time.monotonic())
                    nxt = int(page.get('next'))
                    if nxt == cursor:
                        break
                    cursor = nxt
            snapshots = [cluster.status(m) for m in cluster.members]
            if all(s and int(s.get('x_events')) == count for s in snapshots) and len({s.get('x_hash') for s in snapshots}) == 1:
                status = 'PASS'
                break
            time.sleep(.2)
        elapsed = time.monotonic() - begin
        snapshots = [cluster.status(m) for m in cluster.members]
        metrics = []
        for mid in cluster.members:
            with cluster.client(mid) as client:
                metrics.append(client.metrics())
        latencies = sorted((finished[k] - value) * 1000 for k, value in started.items() if k in finished)
        percentile = lambda q: latencies[min(len(latencies) - 1, int((len(latencies) - 1) * q))] if latencies else None
        result = dict(run_id=run_id, timestamp_utc=datetime.now(timezone.utc).isoformat(), algorithm='hashgraph',
                      language='python', os=platform.system(), nodes=4, f=1, events=count, clients=clients,
                      committed=len(finished), pending=count-len(finished), errors=len(errors), seconds=elapsed,
                      throughput_eps=len(finished)/elapsed, latency_mean_ms=sum(latencies)/len(latencies) if latencies else None,
                      latency_p95_ms=percentile(.95), rpc_messages=sum(int(m.get('x_gossip_messages')) for m in metrics),
                      rpc_bytes=sum(int(m.get('x_gossip_bytes')) for m in metrics),
                      storage_bytes=sum(p.stat().st_size for p in root.rglob('*') if p.is_file()),
                      history_hash=snapshots[0].get('x_hash'), status=status)
        fields = Path('benchmark/results-schema.csv').read_text().strip().split(',')
        with (root / 'result.csv').open('w', newline='') as output:
            writer = csv.DictWriter(output, fieldnames=fields)
            writer.writeheader()
            writer.writerow(result)
        result['latency_p99_ms'] = percentile(.99)
        result['dag_events'] = [s.get('x_dag') for s in snapshots]
        (root / 'result.json').write_text(json.dumps(result, indent=2))
        print(json.dumps(result, indent=2), flush=True)
        return status == 'PASS'
    finally:
        cluster.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--events', type=int, default=100)
    parser.add_argument('--clients', type=int, default=8)
    args = parser.parse_args()
    raise SystemExit(0 if run(args.events, args.clients) else 1)
