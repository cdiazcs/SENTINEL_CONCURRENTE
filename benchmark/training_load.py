import argparse
import csv
import json
import os
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path

from ai.training.manifest import create_fixture
from ai.training.pipeline import train
from tests.integration.training_cluster import TrainingCluster


def run(root, repeats=3):
    root = Path(root).resolve()
    os.environ['SENTINEL_DATA_DIR'] = str(root)
    dataset = root / 'dataset'
    if not (dataset / 'manifest.json').exists():
        create_fixture(dataset, per_participant=40)
    cluster = TrainingCluster(root / 'processes', dataset)
    setup = time.perf_counter()
    cluster.start()
    setup = time.perf_counter() - setup
    results = []
    try:
        expected = None
        for mode, workers in [('sequential', 1), ('concurrent', 2), ('concurrent', 4), ('distributed', 2), ('distributed', 3)]:
            for repetition in range(repeats):
                metrics, meta, _ = train(dataset, mode, workers, cluster.endpoints[:workers], cluster.token)
                if expected is None:
                    expected = metrics['weights_hash']
                if metrics['weights_hash'] != expected:
                    raise AssertionError('modelos semanticamente diferentes')
                row = {k: v for k, v in metrics.items() if k not in ('centroids', 'evaluation')}
                row.update(repetition=repetition + 1, model_id=meta['version'], status='PASS')
                results.append(row)
        baseline = statistics.mean(r['total_s'] for r in results if r['mode'] == 'sequential')
        for row in results:
            row['speedup'] = baseline / row['total_s']
            row['efficiency'] = row['speedup'] / row['workers']
        report = dict(dataset='synthetic', real_facial_evaluation='PENDING', worker_setup_s=setup,
                      note='Workers preiniciados y dataset previamente sincronizado; TCP incluido en total_s', results=results)
        (root / 'results.json').write_text(json.dumps(report, indent=2))
        fields = sorted(set().union(*(row.keys() for row in results)))
        with (root / 'results.csv').open('w', newline='') as output:
            writer = csv.DictWriter(output, fieldnames=fields)
            writer.writeheader()
            writer.writerows(results)
        summary = []
        for mode, workers in [('sequential', 1), ('concurrent', 2), ('concurrent', 4), ('distributed', 2), ('distributed', 3)]:
            rows = [r for r in results if r['mode'] == mode and r['workers'] == workers]
            seconds = statistics.mean(r['total_s'] for r in rows)
            summary.append(dict(mode=mode, workers=workers, total_s=seconds, speedup=baseline/seconds,
                                efficiency=baseline/seconds/workers, model=rows[-1]['model_id']))
        print(json.dumps(dict(root=str(root), worker_setup_s=setup, summary=summary), indent=2))
    finally:
        cluster.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--output', default='build/training-benchmark-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S'))
    parser.add_argument('--repeats', type=int, default=3)
    args = parser.parse_args()
    run(args.output, args.repeats)
