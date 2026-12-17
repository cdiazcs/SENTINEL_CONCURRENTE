import argparse
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from benchmark.experiment import atomic_json


def main():
    parser=argparse.ArgumentParser(description='Regresiones reproducibles sin PowerShell ni instalaciones')
    parser.add_argument('--output',required=True)
    parser.add_argument('--portable',action='store_true')
    args=parser.parse_args()
    root=Path(args.output);root.mkdir(parents=True,exist_ok=False)
    env=dict(os.environ,GOCACHE=str(Path('build/go-cache').resolve()),CGO_ENABLED='1',PYTHONUTF8='1')
    reports=[]
    def run(name,command,timeout=600):
        begin=time.monotonic()
        report=dict(name=name,command=command,status='PENDING',exit_code=None)
        if not shutil.which(command[0]):report['reason']='herramienta ausente'
        else:
            try:
                with (root/(name+'.log')).open('wb') as output:
                    proc=subprocess.run(command,stdout=output,stderr=subprocess.STDOUT,env=env,timeout=timeout)
                report.update(status='PASS' if proc.returncode==0 else 'FAIL',exit_code=proc.returncode)
            except (OSError,subprocess.TimeoutExpired) as error:report.update(status='FAIL',reason=str(error))
        report['elapsed_seconds']=time.monotonic()-begin;reports.append(report);atomic_json(root/'results.json',reports)
        print(json.dumps(report,ensure_ascii=False),flush=True)
        return report['status']=='PASS'
    if args.portable:
        run('python-portable',[sys.executable,'-X','utf8','-m','unittest','tests.python.test_protocol_v02','tests.python.test_events',
            'tests.python.test_sender','tests.python.test_dashboard','tests.python.test_vision_storage','tests.python.test_blobs_portable','-v'])
    else:
        sources=[str(p) for p in Path('nodes/java/src').rglob('*.java')]+['nodes/java/Node.java','nodes/java/Client.java']
        compiled=run('java-compile',['javac','--release','21','-encoding','UTF-8','-d','build/java',*sources],180)
        if compiled:
            tests=[str(p) for p in Path('nodes/java/test').rglob('*.java')]
            if run('java-test-compile',['javac','--release','21','-encoding','UTF-8','-d','build/java-test',*sources,*tests],180):
                run('java-suite',['java','-cp','build/java'+os.pathsep+'build/java-test','sentinel.AllTests'])
        run('go-test',['go','test','-count=1','./...'])
        run('go-vet',['go','vet','./...'])
        run('go-race',['go','test','-race','-trimpath','-ldflags=-s','-run','TestPB46','-count=1','./nodes/go/consensus/pbft'])
        run('python-suite',[sys.executable,'-X','utf8','-m','unittest','discover','-s','tests','-t','.','-v'])
        run('javascript',['node','--check','client/static/app.js'])
        run('service-worker',['node','--check','client/static/service-worker.js'])
    run('protocol-oracle',[sys.executable,'-X','utf8','common/test-vectors/v02-draft/oracle_v02.py'])
    return 1 if any(r['status']=='FAIL' for r in reports) else 0


if __name__=='__main__':raise SystemExit(main())
