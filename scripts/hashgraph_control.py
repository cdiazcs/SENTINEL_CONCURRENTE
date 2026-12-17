import argparse
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from nodes.python.config import load_cluster


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--config', default='config/cluster-hashgraph4.example.conf')
    parser.add_argument('--keys', default='data/hashgraph-keys')
    parser.add_argument('--id')
    parser.add_argument('--init-keys', action='store_true')
    args = parser.parse_args()
    base = [sys.executable, '-m', 'nodes.python.hashgraph_main', '--config', args.config, '--keys', args.keys]
    if args.init_keys:
        return subprocess.call(base + ['--init-keys'])
    ids = [args.id] if args.id else [m.id for m in load_cluster(args.config).members]
    processes = []
    try:
        for mid in ids:
            processes.append(subprocess.Popen(base + ['--id', mid]))
        while processes:
            for proc in processes:
                if proc.poll() is not None:
                    return proc.returncode or 1
            try:
                processes[0].wait(timeout=1)
            except subprocess.TimeoutExpired:
                pass
    except KeyboardInterrupt:
        return 0
    finally:
        # Conservamos los handles de los únicos procesos que podemos detener.
        for proc in processes:
            if proc.poll() is None:
                proc.terminate()
                proc.wait(15)


if __name__ == '__main__':
    raise SystemExit(main())
