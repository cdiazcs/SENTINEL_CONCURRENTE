import csv
import hashlib
import json
import os
import platform
import queue
import shutil
import statistics
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from ai.vision.sender import ClusterSender
from client.cluster_client import ClusterClient
from nodes.python import protocol_v02 as p
from nodes.python.config import load_cluster
from tests.integration.procs import free_port

ALGORITHMS = ('raft', 'multipaxos', 'pbft', 'hashgraph')
FIELDS = ('algorithm requested_events nodes clients sent committed pending rejected errors elapsed_seconds '
          'throughput_events_per_second mean_latency_ms median_latency_ms p95_latency_ms p99_latency_ms max_latency_ms '
          'messages_sent messages_received bytes_sent bytes_received storage_bytes recovery_ms convergence_ms status').split()


def memory_bytes(pid=None):
    try:
        if os.name=='nt':
            import ctypes
            from ctypes import wintypes
            if pid is None:
                class Memory(ctypes.Structure):
                    _fields_=[('length',wintypes.DWORD),('load',wintypes.DWORD)]+[(k,ctypes.c_ulonglong) for k in ('total','available','page_total','page_available','virtual_total','virtual_available','extended')]
                value=Memory();value.length=ctypes.sizeof(value)
                if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(value)):return value.total
            else:
                class Counters(ctypes.Structure):
                    _fields_=[('cb',wintypes.DWORD),('faults',wintypes.DWORD)]+[(k,ctypes.c_size_t) for k in ('peak','working','qpeak','quota','ppeak','pool','page','pagepeak')]
                api=ctypes.windll.kernel32
                api.OpenProcess.restype=wintypes.HANDLE
                api.CloseHandle.argtypes=[wintypes.HANDLE]
                handle=api.OpenProcess(0x410,False,pid)
                if handle:
                    try:
                        value=Counters();value.cb=ctypes.sizeof(value)
                        ctypes.windll.psapi.GetProcessMemoryInfo.argtypes=[wintypes.HANDLE,ctypes.c_void_p,wintypes.DWORD]
                        if ctypes.windll.psapi.GetProcessMemoryInfo(handle,ctypes.byref(value),value.cb):return value.working
                    finally:api.CloseHandle(handle)
        elif pid is None:
            return os.sysconf('SC_PHYS_PAGES')*os.sysconf('SC_PAGE_SIZE')
        else:
            for line in Path('/proc',str(pid),'status').read_text().splitlines():
                if line.startswith('VmRSS:'):return int(line.split()[1])*1024
    except (OSError,ValueError,AttributeError):
        pass
    return None


def atomic_json(path, value):
    path = Path(path)
    temporary = path.with_suffix('.tmp')
    with temporary.open('w', encoding='utf-8') as output:
        json.dump(value, output, ensure_ascii=False, indent=2)
        output.flush()
        os.fsync(output.fileno())
    os.replace(temporary, path)


def prepare(algorithm=None):
    if algorithm in (None,'raft','multipaxos') and not Path('build/java/sentinel/consensus/raft/RaftMain.class').exists():
        sources = [str(p) for p in Path('nodes/java/src').rglob('*.java')]+['nodes/java/Node.java','nodes/java/Client.java']
        subprocess.run(['javac','--release','21','-encoding','UTF-8','-d','build/java',*sources], check=True, timeout=120)
    binary = Path('build/go/common-pbft'+('.exe' if os.name=='nt' else '')).resolve()
    binary.parent.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, GOCACHE=str(Path('build/go-cache').resolve()))
    if algorithm in (None,'pbft'):
        subprocess.run(['go','build','-trimpath','-ldflags=-s','-o',str(binary),'./nodes/go/cmd/pbft'], check=True, env=env, timeout=180)
    return str(binary)


class Cluster:
    def __init__(self, algorithm, root, binary, nodes=4, deadline=None, config=None, keys=None):
        self.root, self.algorithm, self.binary = Path(root).resolve(), algorithm, binary
        self.root.mkdir(parents=True, exist_ok=True)
        self.deadline = deadline or time.monotonic()+600
        self.processes, self.logs, self.lock = {}, {}, threading.RLock()
        self.stopped = False
        self.external = config is not None
        if config:
            self.conf = str(Path(config).resolve())
            self.cluster = load_cluster(self.conf)
            if self.cluster.algo != algorithm:
                raise ValueError('configuración de otro algoritmo')
            if len(self.cluster.members)!=nodes:raise ValueError('cantidad de nodos distinta de --nodes')
        else:
            ids = ['n'+str(i+1) for i in range(nodes)]
            ports = []
            import socket
            for _ in ids:
                while True:
                    port = free_port()
                    if port > 64000 or any(abs(port-q) in (0,1000) for q in ports): continue
                    try:
                        with socket.socket() as probe: probe.bind(('127.0.0.1',port+1000))
                        ports.append(port);break
                    except OSError: pass
            lines = ['cluster.name=campaign-'+algorithm,'cluster.algo='+algorithm,'cluster.members='+','.join(ids)]
            lang = 'go' if algorithm=='pbft' else 'python' if algorithm=='hashgraph' else 'java'
            for mid,port in zip(ids,ports):
                lines += [f'node.{mid}.host=127.0.0.1',f'node.{mid}.port={port}',f'node.{mid}.lang={lang}',
                          f'node.{mid}.data_dir='+str(self.root/mid)]
            self.conf = str(self.root/'cluster.conf')
            Path(self.conf).write_text('\n'.join(lines)+'\n', encoding='utf-8')
            self.cluster = load_cluster(self.conf)
        self.ids = [m.id for m in self.cluster.members]
        self.keys = str(Path(keys).resolve()) if keys else str(self.root/'keys')
        if algorithm=='pbft' and not config:
            subprocess.run([binary,'keygen','-config',self.conf,'-keys',self.keys],check=True,capture_output=True,timeout=max(.1,self.deadline-time.monotonic()))
        elif algorithm=='hashgraph' and not config:
            from consensus.hashgraph.identity import initialize_keys
            initialize_keys(self.keys,self.ids)
        self.client = ClusterClient.from_file(self.conf,connect_timeout=.3,read_timeout=1)

    def check(self):
        if time.monotonic() >= self.deadline or self.stopped: raise TimeoutError('límite del experimento')

    def spawn(self, name, command):
        with self.lock:
            self.check()
            output = (self.root/(name+'.log')).open('ab')
            flags = subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0
            try:
                proc = subprocess.Popen(command,stdin=subprocess.DEVNULL,stdout=output,stderr=subprocess.STDOUT,creationflags=flags)
            except OSError:
                output.close()
                raise
            self.processes[name], self.logs[name] = proc, output
            atomic_json(self.root/'processes.json',[dict(id=k,pid=v.pid,owned=True,alive=v.poll() is None,command=v.args) for k,v in self.processes.items()])
            return proc

    def start(self, index):
        if self.external: return
        mid = self.ids[index]
        if self.algorithm in ('raft','multipaxos'):
            package = 'raft.RaftMain' if self.algorithm=='raft' else 'multipaxos.MultiPaxosMain'
            command = ['java','-cp','build/java','sentinel.consensus.'+package,'--config',self.conf,'--id',mid]
        elif self.algorithm=='pbft':
            command = [self.binary,'node','-config',self.conf,'-id',mid,'-keys',self.keys,'-lab-faults']
        else:
            command = [sys.executable,'-m','nodes.python.hashgraph_main','--config',self.conf,'--keys',self.keys,'--id',mid]
        proc = self.spawn(mid,command)
        end = min(self.deadline,time.monotonic()+30)
        while time.monotonic()<end:
            self.check()
            if proc.poll() is not None: raise RuntimeError('nodo terminó: '+mid)
            try:
                if self.client.status_of(mid,self.client.addr_of(mid))['reachable']: return
            except Exception: pass
            time.sleep(.05)
        raise TimeoutError('nodo no disponible: '+mid)

    def stop(self, index):
        with self.lock:
            proc = self.processes.get(self.ids[index])
            if proc and proc.poll() is None:
                proc.kill();proc.wait(5)
            output = self.logs.pop(self.ids[index],None)
            if output: output.close()

    def close(self):
        with self.lock:
            self.stopped = True
            for proc in self.processes.values():
                if proc.poll() is None: proc.kill()
            for proc in self.processes.values():
                try: proc.wait(5)
                except subprocess.TimeoutExpired: pass
            for output in self.logs.values(): output.close()
            self.logs.clear()
        self.client.close()

    def histories(self):
        histories = []
        for mid in self.ids:
            items, cursor = [], 0
            while True:
                self.check()
                page = self.client.events(mid,cursor,100)
                items.extend((e['eid'],e['hash']) for e in page['events'])
                if page['count']<100: break
                cursor = page['next']
            histories.append(items)
        return histories


def event(index):
    return p.Event('bench-e'+str(index),'synthetic-bench',1700000000000+index,'synthetic.benchmark',
                   dict(demo='true',value='x'*128,index=str(index)))


class StreamSender:
    def __init__(self, cluster):
        self.cluster = cluster
        self.proc = subprocess.Popen([cluster.binary,'verify-stream','-config',cluster.conf,'-keys',cluster.keys],
                                     stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,text=True,encoding='utf-8')

    def submit(self, ev, rid):
        self.proc.stdin.write(p.encode(p.Envelope('SUBMIT_EVENT',rid,'common-bench',dict(event=ev.canonical())))+'\n')
        self.proc.stdin.flush()
        response = json.loads(self.proc.stdout.readline())
        if response.get('eid') != ev.eid or response.get('rid') != rid or response.get('hash') != ev.sha256():
            raise ValueError('respuesta de otra operación')
        if response.get('outcome')=='committed' and (response.get('verified') is not True or len(set(response.get('matching',[]))) < (len(self.cluster.ids)-1)//3+1):
            raise ValueError('confirmación PBFT insuficiente')
        return response

    def close(self):
        if self.proc.poll() is None: self.proc.kill()
        self.proc.wait(5)
        self.proc.stdin.close();self.proc.stdout.close()


def run(algorithm,count,clients,root,binary,timeout=600,nodes=4,config=None,platform_label='local',keys=None):
    root = Path(root);root.mkdir(parents=True,exist_ok=False)
    start = time.monotonic();deadline=start+timeout
    result = {k:None for k in FIELDS}
    result.update(algorithm=algorithm,requested_events=count,nodes=nodes,clients=clients,sent=0,committed=0,pending=0,
                  rejected=0,errors=0,status='FAILED',timestamp_utc=datetime.now(timezone.utc).isoformat(),
                  physical_hosts=1 if not config else None,network='loopback' if not config else 'configured',platform=platform_label,
                  os=platform.platform(),payload_bytes=128,persistence='enabled',authentication='Ed25519' if algorithm in ('pbft','hashgraph') else 'CFT',
                  ram_bytes=memory_bytes(),cpu=platform.processor(),logical_cpus=os.cpu_count(),history_validated=False,timeout_seconds=timeout,
                  max_node_rss_bytes=2*1024**3,peak_node_rss_bytes=None)
    cluster,senders,threads = None,[],[]
    stop = threading.Event();mutex=threading.Lock();next_index=0
    latencies,confirmed,expected = [],{},{}
    def expire():
        if not stop.wait(max(0,deadline-time.monotonic())):
            stop.set()
            for sender in list(senders):
                try: sender.close()
                except Exception: pass
            if cluster: cluster.close()
    timer = threading.Thread(target=expire,daemon=True);timer.start()
    try:
        cluster = Cluster(algorithm,root/'cluster',binary,nodes,deadline,config,keys)
        for i in range(len(cluster.ids)): cluster.start(i)
        if config and any(cluster.histories()):raise ValueError('la campaña exige historiales inicialmente vacíos')
        def worker():
            nonlocal next_index
            sender = StreamSender(cluster) if algorithm=='pbft' else ClusterSender(cluster.conf)
            with mutex: senders.append(sender)
            try:
                while not stop.is_set() and time.monotonic()<deadline:
                    with mutex:
                        if next_index>=count: break
                        index=next_index;next_index+=1
                        ev=event(index);expected[ev.eid]=ev.sha256()
                    begun=time.monotonic()
                    attempted=False
                    while not stop.is_set() and time.monotonic()<deadline:
                        try:
                            if not attempted:
                                with mutex:result['sent']+=1
                                attempted=True
                            answer=sender.submit(ev,'bench-r'+str(index))
                            if stop.is_set() or time.monotonic()>=deadline:break
                            if answer['outcome']=='committed':
                                with mutex:
                                    confirmed[ev.eid]=ev.sha256();latencies.append((time.monotonic()-begun)*1000)
                                break
                            if answer['outcome']=='rejected':
                                with mutex: result['rejected']+=1
                                break
                        except Exception:
                            with mutex: result['errors']+=1
                        stop.wait(.02)
            finally:
                sender.close()
        threads=[threading.Thread(target=worker,daemon=True) for _ in range(clients)]
        for thread in threads: thread.start()
        last_progress=0
        while any(t.is_alive() for t in threads):
            cluster.check()
            now=time.monotonic()
            if now-last_progress>=2:
                usage=[memory_bytes(proc.pid) for proc in cluster.processes.values() if proc.poll() is None]
                if usage and all(v is not None for v in usage):
                    result['peak_node_rss_bytes']=max(result['peak_node_rss_bytes'] or 0,sum(usage))
                    if sum(usage)>result['max_node_rss_bytes']:raise MemoryError('RESOURCE_LIMIT: réplicas exceden 2 GiB de RSS')
                with mutex:
                    result.update(committed=len(confirmed),pending=result['sent']-len(confirmed)-result['rejected'],elapsed_seconds=now-start)
                    atomic_json(root/'progress.json',result)
                last_progress=now
            stop.wait(.1)
        for thread in threads: thread.join(1)
        convergence_start=time.monotonic()
        while True:
            cluster.check()
            histories=cluster.histories()
            if all(len(h)==count for h in histories):
                valid = histories.count(histories[0])==len(histories) and len(dict(histories[0]))==count and dict(histories[0])==expected
                result['history_validated']=valid
                result['application_history_sha256']=hashlib.sha256(json.dumps(histories[0],separators=(',',':')).encode()).hexdigest()
                result['status']='SUCCESS' if valid and len(confirmed)==count and not result['rejected'] else 'INVALID_RESULT'
                break
            stop.wait(.1)
        result['convergence_ms']=(time.monotonic()-convergence_start)*1000
    except TimeoutError:
        result['status']='TIMEOUT'
    except Exception as error:
        result.update(status='TIMEOUT' if time.monotonic()>=deadline else 'FAILED',failure=type(error).__name__+': '+str(error)[:200])
    finally:
        measured_end=min(time.monotonic(),deadline)
        stop.set()
        for sender in list(senders):
            try: sender.close()
            except Exception: pass
        if cluster: cluster.close()
        for thread in threads: thread.join(5)
        result.update(committed=len(confirmed),pending=result['sent']-len(confirmed)-result['rejected'],not_sent=count-result['sent'],
                      elapsed_seconds=measured_end-start,throughput_events_per_second=len(confirmed)/max(.001,measured_end-start),
                      storage_bytes=sum(f.stat().st_size for f in (root/'cluster').rglob('*') if f.is_file()))
        ordered=sorted(latencies)
        if ordered:
            result.update(mean_latency_ms=statistics.mean(ordered),median_latency_ms=statistics.median(ordered),
                          p95_latency_ms=ordered[int((len(ordered)-1)*.95)],p99_latency_ms=ordered[int((len(ordered)-1)*.99)],max_latency_ms=max(ordered))
        result['all_owned_processes_stopped']=not cluster or all(v.poll() is not None for v in cluster.processes.values())
        result['all_workers_stopped']=all(not t.is_alive() for t in threads)
        if result['status']=='SUCCESS' and not result['all_workers_stopped']: result['status']='INVALID_RESULT'
        atomic_json(root/'result.json',result)
        with (root/'result.csv').open('w',newline='',encoding='utf-8') as output:
            writer=csv.DictWriter(output,fieldnames=FIELDS,extrasaction='ignore');writer.writeheader();writer.writerow(result)
    return result
