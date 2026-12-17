import argparse
import csv
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from benchmark.experiment import ALGORITHMS, FIELDS, atomic_json, prepare, run


def main():
    parser=argparse.ArgumentParser(description='Campaña secuencial con plazo por experimento')
    parser.add_argument('--mode',choices=('quick','full'),default='quick')
    parser.add_argument('--algorithm',choices=ALGORITHMS)
    parser.add_argument('--events',type=int)
    parser.add_argument('--nodes',type=int,default=4)
    parser.add_argument('--clients',type=int,default=8)
    parser.add_argument('--repetitions',type=int,default=1)
    parser.add_argument('--timeout',type=float,default=600)
    parser.add_argument('--output')
    parser.add_argument('--config')
    parser.add_argument('--keys')
    parser.add_argument('--platform',default='local')
    args=parser.parse_args()
    if not 0<args.timeout<=600 or not 1<=args.clients<=32 or not 1<=args.repetitions<=20 or not 3<=args.nodes<=4 or (args.events is not None and not 1<=args.events<=1000000):
        parser.error('límites: 600 s, 32 clientes, 20 repeticiones, 3/4 nodos, 1 millón de eventos')
    algorithms=[args.algorithm] if args.algorithm else ALGORITHMS
    if any(a in ('pbft','hashgraph') for a in algorithms) and args.nodes!=4: parser.error('PBFT/Hashgraph requieren cuatro nodos')
    if args.config and (not args.algorithm or not args.events or args.repetitions!=1): parser.error('config externa requiere algoritmo, carga explícita y una corrida sobre historial vacío')
    if args.config and args.algorithm=='pbft' and not args.keys:parser.error('PBFT externo requiere --keys con claves públicas autorizadas')
    loads=[args.events] if args.events else [1000,10000] if args.mode=='quick' else [1000,10000,100000,1000000]
    root=Path(args.output or 'build/comparative-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f'))
    root.mkdir(parents=True,exist_ok=False)
    binary=prepare(args.algorithm)
    metadata=dict(arguments=vars(args),versions={})
    for language,command in [('python',[sys.executable,'--version']),('java',['java','-version']),('go',['go','version'])]:
        try:
            proc=subprocess.run(command,capture_output=True,text=True,timeout=10)
            metadata['versions'][language]=(proc.stdout+proc.stderr).strip()
        except OSError:
            metadata['versions'][language]=None
    atomic_json(root/'metadata.json',metadata)
    reports=[]
    for algorithm in algorithms:
        for count in loads:
            for rep in range(args.repetitions):
                name=f'{algorithm}-{count}-{rep+1}'
                print('START '+name,flush=True)
                result=run(algorithm,count,args.clients,root/name,binary,args.timeout,args.nodes,args.config,args.platform,args.keys)
                result.update(repetition=rep+1,directory=str(root/name));reports.append(result)
                atomic_json(root/'results.json',reports)
                with (root/'results.csv').open('w',newline='',encoding='utf-8') as output:
                    writer=csv.DictWriter(output,fieldnames=FIELDS,extrasaction='ignore');writer.writeheader();writer.writerows(reports)
                print(json.dumps({k:result[k] for k in ('algorithm','requested_events','status','committed','elapsed_seconds','throughput_events_per_second')},ensure_ascii=False),flush=True)
    print('Resultados: '+str(root),flush=True)
    return 0 if all(r['status']=='SUCCESS' for r in reports) else 1


if __name__=='__main__': raise SystemExit(main())
