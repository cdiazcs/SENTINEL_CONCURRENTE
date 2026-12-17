import argparse
import json
import socket
import sys
import time
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from benchmark.experiment import atomic_json
from client.cluster_client import ClusterClient
from nodes.python.config import load_cluster
from storage.blobs import call,load_config


def main():
    parser=argparse.ArgumentParser(description='Sonda TCP de endpoints autorizados; no acredita hardware por sí sola')
    parser.add_argument('--deployment',required=True)
    parser.add_argument('--config',required=True)
    parser.add_argument('--blob-config',required=True)
    parser.add_argument('--network',choices=('LAN','Wi-Fi','local','WSL'),required=True)
    parser.add_argument('--output',required=True)
    parser.add_argument('--timeout',type=float,default=60)
    args=parser.parse_args()
    if not 0<args.timeout<=600:parser.error('timeout fuera de 1..600')
    deadline=time.monotonic()+args.timeout
    if Path(args.output).exists():raise FileExistsError('usar un informe nuevo')
    deployment=json.loads(Path(args.deployment).read_text(encoding='utf-8'))
    cfg=load_cluster(args.config)
    endpoints=[(m.id,m.host,m.port) for m in cfg.members]+[(m.id+'-rpc',m.host,m.port+1000) for m in cfg.members]
    for name,service in deployment['services'].items():endpoints.append((name,deployment['laptops'][service['laptop']],service['port']))
    for service in deployment['workers']+deployment.get('repositories',[]):endpoints.append((service['id'],deployment['laptops'][service['laptop']],service['port']))
    observations=[]
    for name,host,port in endpoints:
        begin=time.monotonic()
        try:
            if time.monotonic()>=deadline:raise TimeoutError('presupuesto de verificación agotado')
            with socket.create_connection((host,port),timeout=min(1,max(.01,deadline-time.monotonic()))):pass
            observations.append(dict(service=name,host=host,port=port,tcp='PASS',latency_ms=(time.monotonic()-begin)*1000))
        except OSError as error:observations.append(dict(service=name,host=host,port=port,tcp='UNREACHABLE',error=str(error)))
    client=ClusterClient.from_file(args.config,connect_timeout=.3,read_timeout=1)
    histories=[];complete=[]
    try:
        for mid,_ in client.members:
            items=[];cursor=0
            while len(items)<100000:
                if time.monotonic()>=deadline:raise TimeoutError('presupuesto de verificación agotado')
                page=client.events(mid,cursor,100);items.extend((e['eid'],e['hash']) for e in page['events'])
                if page['count']<100:break
                cursor=page['next']
            histories.append(items)
            complete.append(page['count']<100 or page.get('node_events')==len(items))
        history_status='MATCH' if len(histories)==len(cfg.members) and all(h==histories[0] for h in histories) else 'MISMATCH'
        if history_status=='MATCH' and not all(complete):history_status='MATCH_PREFIX_ONLY'
    except Exception as error:history_status='UNAVAILABLE: '+type(error).__name__
    finally:client.close()
    config=load_config(args.blob_config);repos=[]
    for repo in config['repositories']:
        try:
            if time.monotonic()>=deadline:raise TimeoutError('presupuesto de verificación agotado')
            repos.append(dict(repository=repo['id'],status=call(repo,config,'BLOB_STATUS')['kind']))
        except Exception as error:repos.append(dict(repository=repo['id'],status=type(error).__name__))
    report=dict(network_label=args.network,physical_hosts='PENDING_OPERATOR_OBSERVATION',offline='PENDING',mobile='PENDING',cameras='PENDING',
                observations=observations,history=history_status,history_complete=complete,counts=[len(h) for h in histories],repositories=repos,
                note='TCP abierto no prueba laptop independiente, Wi-Fi, cámara ni instalación PWA; repetir bajo carga y tras fallo.')
    output=Path(args.output);output.parent.mkdir(parents=True,exist_ok=True);atomic_json(output,report)
    print(json.dumps(report,ensure_ascii=False,indent=2))
    return 0 if all(r['tcp']=='PASS' for r in observations) and history_status=='MATCH' else 1


if __name__=='__main__':raise SystemExit(main())
