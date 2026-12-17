import argparse
import csv
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from benchmark.experiment import ALGORITHMS, Cluster, atomic_json, event, prepare
from ai.vision.sender import ClusterSender


def campaign(algorithm,root,binary,timeout):
    root.mkdir(parents=True,exist_ok=False)
    begin=time.monotonic();cluster=None;sender=None
    report=dict(algorithm=algorithm,status='FAILED',physical_hosts=1,nodes=4,network='loopback',steps=[],
                sent=0,committed=0,pending=0,duplicates=None,confirmed_lost=None,errors=0,
                detection_ms=None,election_ms=None,no_confirmation_ms=None,recovery_ms=None,convergence_ms=None)
    operations={};confirmed={}
    try:
        cluster=Cluster(algorithm,root/'cluster',binary,deadline=begin+timeout)
        for i in range(4):cluster.start(i)
        sender=ClusterSender(cluster.conf,binary,cluster.keys)
        def submit(index):
            ev=event(index);operations[ev.eid]=ev.sha256();report['sent']=len(operations)
            answer=sender.submit(ev,'fault-r'+str(index))
            if answer['outcome']=='committed': confirmed[ev.eid]=ev.sha256()
            return answer['outcome']=='committed'
        def wait(predicate,seconds=45):
            from nodes.python.transport import TransportError
            end=min(cluster.deadline,time.monotonic()+seconds)
            while time.monotonic()<end:
                cluster.check()
                try:
                    if predicate():return
                except TransportError:
                    pass
                time.sleep(.1)
            raise TimeoutError('condición de recuperación incumplida')
        for index in range(5):wait(lambda i=index:submit(i))
        def converged():
            histories=cluster.histories()
            return all(h==histories[0] for h in histories) and dict(histories[0])==operations
        wait(converged)
        report['steps'].append('baseline_exact_history')
        statuses=[cluster.client.status_of(mid,cluster.client.addr_of(mid)) for mid in cluster.ids]
        victim=next((i for i,s in enumerate(statuses) if s.get('role') in ('leader','primary')),3)
        report['failure']=dict(type='one_process_crash',node=cluster.ids[victim],role=statuses[victim].get('role'))
        failure_start=time.monotonic();cluster.stop(victim)
        wait(lambda:not cluster.client.status_of(cluster.ids[victim],cluster.client.addr_of(cluster.ids[victim]))['reachable'],5)
        report['detection_ms']=(time.monotonic()-failure_start)*1000
        wait(lambda:submit(5),60)
        first_after=time.monotonic()
        report['no_confirmation_ms']=(first_after-failure_start)*1000
        for index in range(6,10):wait(lambda i=index:submit(i),60)
        if algorithm!='hashgraph':
            current=[cluster.client.status_of(mid,cluster.client.addr_of(mid)) for i,mid in enumerate(cluster.ids) if i!=victim]
            report['leader_after']=next((s['id'] for s in current if s.get('role') in ('leader','primary')),None)
        report['steps'].append('progress_with_one_replica_down')
        other=next(i for i in range(4) if i!=victim)
        cluster.stop(other)
        quorum_start=time.monotonic()
        if submit(10):raise AssertionError('confirmación sin quorum')
        report['steps'].append('no_false_confirmation_without_quorum')
        restart=time.monotonic();cluster.start(victim)
        wait(lambda:submit(10),90)
        report['recovery_ms']=(time.monotonic()-restart)*1000
        report['quorum_interruption_ms']=(time.monotonic()-quorum_start)*1000
        cluster.start(other)
        convergence=time.monotonic();wait(converged,90)
        report['convergence_ms']=(time.monotonic()-convergence)*1000
        histories=cluster.histories();items=histories[0]
        report.update(status='SUCCESS',duplicates=len(items)-len(dict(items)),confirmed_lost=len(set(confirmed)-set(dict(items))),history_validated=True)
        report['steps'].append('both_restarted_exact_application_history')
        atomic_json(root/'history.json',histories)
    except Exception as error:
        report.update(status='TIMEOUT' if isinstance(error,TimeoutError) else 'FAILED',failure=type(error).__name__+': '+str(error)[:300],errors=report['errors']+1)
    finally:
        if sender:sender.close()
        if cluster:cluster.close()
        report.update(committed=len(confirmed),pending=len(operations)-len(confirmed),elapsed_seconds=time.monotonic()-begin,
                      all_owned_processes_stopped=not cluster or all(p.poll() is not None for p in cluster.processes.values()))
        atomic_json(root/'result.json',report)
    return report


def main():
    parser=argparse.ArgumentParser(description='Fallos TCP sobre procesos propios con datos aislados')
    parser.add_argument('--algorithm',choices=ALGORITHMS)
    parser.add_argument('--timeout',type=float,default=240)
    parser.add_argument('--output')
    args=parser.parse_args()
    if not 0<args.timeout<=600:parser.error('timeout fuera de 1..600')
    root=Path(args.output or 'build/faults-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f'))
    root.mkdir(parents=True,exist_ok=False)
    binary=prepare(args.algorithm);reports=[]
    for algorithm in ([args.algorithm] if args.algorithm else ALGORITHMS):
        report=campaign(algorithm,root/algorithm,binary,args.timeout);reports.append(report)
        atomic_json(root/'results.json',reports);print(json.dumps(report,ensure_ascii=False),flush=True)
        fields=['algorithm','status','nodes','sent','committed','pending','errors','duplicates','confirmed_lost','detection_ms','election_ms','no_confirmation_ms','recovery_ms','convergence_ms','elapsed_seconds']
        with (root/'results.csv').open('w',newline='',encoding='utf-8') as output:
            writer=csv.DictWriter(output,fieldnames=fields,extrasaction='ignore');writer.writeheader();writer.writerows(reports)
    return 0 if all(r['status']=='SUCCESS' for r in reports) else 1


if __name__=='__main__':raise SystemExit(main())
