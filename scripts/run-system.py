import argparse
import json
import os
import secrets
import signal
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from benchmark.experiment import ALGORITHMS,atomic_json
from nodes.python.config import load_cluster


def main():
    parser=argparse.ArgumentParser(description='Supervisor offline de servicios propios')
    parser.add_argument('--profile',choices=('local-demo','laptop1','laptop2','laptop3','mobile','benchmark','ubuntu'),default='local-demo')
    parser.add_argument('--algorithm',choices=ALGORITHMS,default='raft')
    parser.add_argument('--action',choices=('plan','run','status','stop'),default='plan')
    parser.add_argument('--root',default='data/deployment')
    parser.add_argument('--run-dir')
    parser.add_argument('--duration',type=float,default=0)
    parser.add_argument('--compile',action='store_true')
    parser.add_argument('--prepare-synthetic',action='store_true')
    parser.add_argument('--events',type=int,default=1000)
    parser.add_argument('--timeout',type=float,default=600)
    parser.add_argument('--base-port',type=int,default=19200)
    parser.add_argument('--port',type=int,default=18080)
    parser.add_argument('--vision-port',type=int,default=19700)
    parser.add_argument('--blob-base-port',type=int,default=19800)
    args=parser.parse_args()
    if args.action in ('status','stop'):
        if not args.run_dir:parser.error('status/stop requieren --run-dir de este supervisor')
        run_dir=Path(args.run_dir)
        record=json.loads((run_dir/'supervisor.json').read_text(encoding='utf-8'))
        if record.get('product')!='SENTINEL-D' or not record.get('identity'):raise ValueError('registro ajeno')
        if args.action=='stop':atomic_json(run_dir/'STOP.json',dict(identity=record['identity']))
        print(json.dumps(record,ensure_ascii=False,indent=2));return 0
    if args.profile in ('local-demo','ubuntu'):
        if args.algorithm!='raft':parser.error('el perfil sintético completo usa Raft; para otros usar perfiles laptop o benchmark')
        command=[sys.executable,'scripts/run-lab-demo.py','--base-port',str(args.base_port),'--port',str(args.port),
                 '--vision-port',str(args.vision_port),'--blob-base-port',str(args.blob_base_port),'--duration',str(args.duration)]
        print(json.dumps(dict(profile=args.profile,command=command,ubuntu_dependencies='requiere NumPy; diagnóstico previo'),ensure_ascii=False))
        return subprocess.call(command) if args.action=='run' else 0
    if args.profile=='benchmark':
        command=[sys.executable,'scripts/run-benchmarks.py','--algorithm',args.algorithm,'--events',str(args.events),'--timeout',str(args.timeout)]
        print(json.dumps(dict(command=command)))
        return subprocess.call(command) if args.action=='run' else 0
    root=Path(args.root).resolve()
    deployment=json.loads((root/'deployment.json').read_text(encoding='utf-8'))
    if args.profile=='mobile':
        primary=deployment['services']['dashboard'];alternate=deployment['services']['dashboard_alt']
        print(json.dumps(dict(main='http://'+deployment['laptops'][primary['laptop']]+':'+str(primary['port']),
                             alternate='http://'+deployment['laptops'][alternate['laptop']]+':'+str(alternate['port']),
                             status='PENDING_PHYSICAL',access_token_file=str(root/'dashboard.token'),pwa='requiere contexto seguro; no APK'),ensure_ascii=False))
        return 0
    conf=root/(args.algorithm+'.conf');blobs=root/(args.algorithm+'-blobs.json')
    cfg=load_cluster(str(conf));number=int(args.profile[-1]);host=deployment['laptops'][args.profile]
    binary=str(Path('build/go/common-pbft'+('.exe' if os.name=='nt' else '')).resolve())
    keys=root/'keys'/args.algorithm
    runtime=root/'runtime'/args.algorithm/args.profile
    services=[]
    def add(name,command,port):services.append(dict(name=name,command=command,host=host,port=port))
    blob_config=json.loads(blobs.read_text(encoding='utf-8'))
    repo=next(r for r in blob_config['repositories'] if r['id']=='e'+str(number))
    add('evidence',[sys.executable,'-m','storage.blobs','--config',str(blobs),'--id',repo['id'],'--data',str(runtime/'evidence')],int(repo['address'].rsplit(':',1)[1]))
    for index,member in enumerate(cfg.members):
        if (index if index<3 else 2)!=number-1:continue
        if args.algorithm in ('raft','multipaxos'):
            main='raft.RaftMain' if args.algorithm=='raft' else 'multipaxos.MultiPaxosMain'
            command=['java','-cp','build/java','sentinel.consensus.'+main,'--config',str(conf),'--id',member.id]
        elif args.algorithm=='pbft':command=[binary,'node','-config',str(conf),'-id',member.id,'-keys',str(keys)]
        else:command=[sys.executable,'-m','nodes.python.hashgraph_main','--config',str(conf),'--id',member.id,'--keys',str(keys)]
        add(member.id,command,member.port)
    dataset=root/'dataset'
    worker=next(w for w in deployment['workers'] if w['laptop']==args.profile)
    coordinator=deployment['services']['coordinator']
    vision=deployment['services']['vision']
    training_address=deployment['laptops'][coordinator['laptop']]+':'+str(coordinator['port'])
    add('worker',[sys.executable,'-m','ai.training.worker','--id',worker['id'],'--dataset',str(dataset),
        '--host',host,'--port',str(worker['port']),'--token-file',str(root/'training.token')],worker['port'])
    if number==1:
        workers=[deployment['laptops'][w['laptop']]+':'+str(w['port']) for w in deployment['workers']]
        add('coordinator',[sys.executable,'-m','ai.training.coordinator','--dataset',str(dataset),'--host',host,'--port',str(coordinator['port']),
            '--token-file',str(root/'training.token'),'--workers',*workers],coordinator['port'])
    if number==2:
        command=[sys.executable,'-m','ai.vision.server','--cluster',str(conf),'--data',str(runtime/'vision'),
            '--cameras','config/cameras-synthetic.example.json','--token-file',str(root/'vision.token'),'--host',host,'--port',str(vision['port']),
            '--blob-config',str(blobs)]
        if args.algorithm=='pbft':command+=['--pbft-binary',binary,'--pbft-keys',str(keys)]
        add('vision',command,vision['port'])
    if number in (1,3):
        port=deployment['services']['dashboard' if number==1 else 'dashboard_alt']['port']
        command=[sys.executable,'client/server.py','--config',str(conf),'--host',host,'--port',str(port),
            '--blob-config',str(blobs),'--vision',deployment['laptops'][vision['laptop']]+':'+str(vision['port']),'--vision-token',str(root/'vision.token'),
            '--training',training_address,'--training-token',str(root/'training.token'),
            '--access-token-file',str(root/'dashboard.token'),'--lab-data',str(runtime/'lab-outbox'),'--demo']
        if args.algorithm=='pbft':command+=['--pbft-binary',binary,'--pbft-keys',str(keys)]
        add('dashboard',command,port)
    print(json.dumps(dict(profile=args.profile,algorithm=args.algorithm,services=services,physical='PENDING',private_keys='solo las claves propias; todas las públicas'),ensure_ascii=False,indent=2),flush=True)
    if args.action!='run':return 0
    if args.compile:
        if args.algorithm=='pbft':
            Path(binary).parent.mkdir(parents=True,exist_ok=True)
            subprocess.run(['go','build','-trimpath','-ldflags=-s','-o',binary,'./nodes/go/cmd/pbft'],check=True)
        elif args.algorithm in ('raft','multipaxos'):
            sources=[str(p) for p in Path('nodes/java/src').rglob('*.java')]+['nodes/java/Node.java','nodes/java/Client.java']
            subprocess.run(['javac','--release','21','-encoding','UTF-8','-d','build/java',*sources],check=True)
    os.environ['SENTINEL_DATA_DIR']=str(root/'training')
    if args.prepare_synthetic:
        from ai.training.manifest import create_fixture
        from ai.training.pipeline import train
        from ai.training.model_store import load_active
        if not (dataset/'manifest.json').exists():create_fixture(dataset)
        try:load_active()
        except FileNotFoundError:train(dataset)
    if not (dataset/'manifest.json').is_file():raise FileNotFoundError('copiar el dataset sintético común o usar --prepare-synthetic')
    # Comprobamos todos los puertos locales antes de iniciar procesos.
    ports=[s['port'] for s in services]+[m.port+1000 for i,m in enumerate(cfg.members) if (i if i<3 else 2)==number-1]
    for port in ports:
        try:
            with socket.socket() as probe:probe.bind((host,port))
        except OSError as error:
            raise OSError(f'puerto no disponible: {host}:{port}; revisar propietario sin detener procesos ajenos') from error
    run_dir=root/'runs'/secrets.token_hex(8);run_dir.mkdir(parents=True,exist_ok=False)
    identity=secrets.token_hex(16);stop=threading.Event();processes=[];logs=[]
    signal.signal(signal.SIGINT,lambda *unused:stop.set());signal.signal(signal.SIGTERM,lambda *unused:stop.set())
    record=dict(product='SENTINEL-D',identity=identity,supervisor_pid=os.getpid(),profile=args.profile,processes=[],state='STARTING')
    atomic_json(run_dir/'supervisor.json',record)
    print('Registro: '+str(run_dir),flush=True)
    try:
        for service in services:
            output=(run_dir/(service['name']+'.log')).open('ab');logs.append(output)
            proc=subprocess.Popen(service['command'],stdin=subprocess.DEVNULL,stdout=output,stderr=subprocess.STDOUT,
                                  creationflags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0)
            processes.append(proc);record['processes'].append(dict(name=service['name'],pid=proc.pid,command=service['command']))
            atomic_json(run_dir/'supervisor.json',record)
            end=time.monotonic()+30;ready=False
            while time.monotonic()<end and not stop.is_set():
                if proc.poll() is not None:raise RuntimeError('componente terminó: '+service['name'])
                try:
                    with socket.create_connection((host,service['port']),timeout=.5):pass
                    ready=True;break
                except OSError:stop.wait(.1)
            if not ready:raise TimeoutError('componente no escuchó: '+service['name'])
        record['state']='RUNNING';atomic_json(run_dir/'supervisor.json',record)
        started=time.monotonic()
        while not stop.wait(.2):
            if any(p.poll() is not None for p in processes):raise RuntimeError('componente terminó; consultar logs')
            if (run_dir/'STOP.json').is_file() and json.loads((run_dir/'STOP.json').read_text())['identity']==identity:break
            if args.duration and time.monotonic()-started>=args.duration:break
    finally:
        for proc in reversed(processes):
            if proc.poll() is None:
                proc.terminate()
                try:proc.wait(10)
                except subprocess.TimeoutExpired:proc.kill();proc.wait(5)
        for output in logs:output.close()
        record['state']='STOPPED';record['exit_codes']=[p.returncode for p in processes];atomic_json(run_dir/'supervisor.json',record)
    return 0


if __name__=='__main__':raise SystemExit(main())
