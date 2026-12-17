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
from nodes.python.config import load_cluster
from nodes.python.client import V2Client
from ai.training.manifest import create_fixture
from ai.training.pipeline import train
from ai.training.model_store import load_active


def main():
    parser=argparse.ArgumentParser(description='Demostración local: Raft, tres fixtures, visión y dashboard')
    parser.add_argument('--data',default='data/lab-synthetic-demo')
    parser.add_argument('--host',default='127.0.0.1')
    parser.add_argument('--port',type=int,default=8080)
    parser.add_argument('--vision-port',type=int,default=9700)
    parser.add_argument('--base-port',type=int,default=9200)
    parser.add_argument('--blob-base-port',type=int,default=9800)
    parser.add_argument('--duration',type=float,default=0)
    parser.add_argument('--training')
    args=parser.parse_args()
    root=Path(args.data).resolve()
    root.mkdir(parents=True,exist_ok=True)
    os.environ['SENTINEL_DATA_DIR']=str(root)
    if not (root/'dataset'/'manifest.json').exists():create_fixture(root/'dataset')
    try:load_active()
    except FileNotFoundError:train(root/'dataset')
    cluster_path=root/'cluster.conf'
    if not cluster_path.exists():
        lines=['cluster.name=demo-raft','cluster.algo=raft','cluster.members=r1,r2,r3']
        for index in (1,2,3):
            lines += [f'node.r{index}.host=127.0.0.1',f'node.r{index}.port={args.base_port+index}',f'node.r{index}.lang=java',
                      f'node.r{index}.data_dir='+str(root/'raft'/('r'+str(index)))]
        cluster_path.write_text('\n'.join(lines)+'\n')
    cluster=load_cluster(str(cluster_path))
    if cluster.algo!='raft' or len(cluster.members)!=3 or any(m.host!='127.0.0.1' for m in cluster.members):
        raise ValueError('el supervisor de demostración solo inicia Raft local')
    blob_path=root/'blobs.json'
    if not blob_path.exists():
        blob_path.write_text(json.dumps(dict(cluster=cluster.name,mode='local-demo',copies=2,token_file='blob.token',
            repositories=[dict(id='e'+str(i),address='127.0.0.1:'+str(args.blob_base_port+i),domain='host-local') for i in (1,2,3)])),encoding='utf-8')
    blob_settings=json.loads(blob_path.read_text(encoding='utf-8'))
    if blob_settings['cluster']!=cluster.name or blob_settings['mode']!='local-demo' or any(not r['address'].startswith('127.0.0.1:') for r in blob_settings['repositories']):
        raise ValueError('repositorios incompatibles con el perfil local')
    blob_ports=[int(r['address'].rsplit(':',1)[1]) for r in blob_settings['repositories']]
    for port in [m.port for m in cluster.members]+[m.port+1000 for m in cluster.members]+[args.port,args.vision_port]+blob_ports:
        with socket.socket() as probe:probe.bind(('127.0.0.1',port))
    if not Path('build/java/sentinel/consensus/raft/RaftMain.class').exists():
        sources=[str(path) for path in Path('nodes/java/src').rglob('*.java')]+['nodes/java/Node.java','nodes/java/Client.java']
        subprocess.run(['javac','--release','21','-encoding','UTF-8','-d','build/java',*sources],check=True)
    for name in ('vision.token','dashboard.token','blob.token'):
        path=root/name
        if not path.exists():
            with path.open('x') as output:output.write(secrets.token_hex(32))
            if os.name!='nt':path.chmod(0o600)
    stop=threading.Event()
    signal.signal(signal.SIGINT,lambda signum,frame:stop.set())
    signal.signal(signal.SIGTERM,lambda signum,frame:stop.set())
    processes,logs=[],[]
    def spawn(name,command):
        output=open(root/(name+'.log'),'ab')
        logs.append(output)
        flags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0
        process=subprocess.Popen(command,stdout=output,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL,creationflags=flags)
        processes.append(process)
    try:
        from storage.blobs import call,load_config
        blob_config=load_config(blob_path)
        for repo in blob_config['repositories']:
            spawn('blob-'+repo['id'],[sys.executable,'-m','storage.blobs','--config',str(blob_path),'--id',repo['id'],'--data',str(root/'repositories'/repo['id'])])
        end=time.monotonic()+15
        available=set()
        while time.monotonic()<end and len(available)<3:
            for repo in blob_config['repositories']:
                try:
                    if call(repo,blob_config,'BLOB_STATUS')['kind']=='BLOB_STATUS':available.add(repo['id'])
                except Exception:pass
            if len(available)<3:stop.wait(.1)
        if len(available)!=3:raise RuntimeError('repositorios no disponibles')
        for member in cluster.members:
            spawn(member.id,['java','-cp','build/java','sentinel.consensus.raft.RaftMain','--config',str(cluster_path),'--id',member.id])
        end=time.monotonic()+20
        ready=False
        while time.monotonic()<end and not stop.is_set():
            for member in cluster.members:
                try:
                    with V2Client.connect(member.addr(),'demo-check',connect_timeout=.2,read_timeout=.5,attempts=1) as client:
                        if client.status().get('role')=='leader':ready=True
                except Exception:pass
            if ready:break
            stop.wait(.1)
        if not ready:raise RuntimeError('Raft no eligió líder; revisar los logs de esta ejecución')
        spawn('vision',[sys.executable,'-m','ai.vision.server','--cluster',str(cluster_path),'--data',str(root/'vision'),
                        '--token-file',str(root/'vision.token'),'--port',str(args.vision_port),'--lab','--blob-config',str(blob_path)])
        command=[sys.executable,'client/server.py','--config',str(cluster_path),'--vision','127.0.0.1:'+str(args.vision_port),
                 '--vision-token',str(root/'vision.token'),'--access-token-file',str(root/'dashboard.token'),
                 '--lab-data',str(root/'lab-outbox'),'--host',args.host,'--port',str(args.port),'--demo','--blob-config',str(blob_path)]
        if args.training:command+=['--training',args.training]
        candidates=[Path('data/benchmarks/results.csv')]
        for pattern in ('build/comparative-*/results.csv','build/training-benchmark-*/results.csv','build/vision-benchmark-*/results.csv'):
            found=sorted(Path('.').glob(pattern))
            if found:candidates.append(max(found,key=lambda path:path.stat().st_mtime))
        for path in candidates:
            if path.is_file():command+=['--benchmark',str(path)]
        spawn('dashboard',command)
        print('DEMO sintética: http://'+args.host+':'+str(args.port),flush=True)
        print('Token de lectura y laboratorio: '+str(root/'dashboard.token')+' (consultar localmente; no publicar)',flush=True)
        print('Ctrl+C conserva datos y detiene únicamente los procesos iniciados aquí.',flush=True)
        started=time.monotonic()
        while not stop.wait(.2):
            for process in processes:
                if process.poll() is not None:raise RuntimeError('un componente terminó; revisar logs en '+str(root))
            if args.duration and time.monotonic()-started>=args.duration:break
    finally:
        for process in reversed(processes):
            if process.poll() is None:
                process.terminate()
                try:process.wait(10)
                except subprocess.TimeoutExpired:
                    process.kill();process.wait(5)
        for output in logs:output.close()


if __name__=='__main__':main()
