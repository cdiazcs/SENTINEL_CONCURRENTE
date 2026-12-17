import argparse
import importlib.util
import json
import os
import platform
import shutil
import socket
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from benchmark.experiment import atomic_json, memory_bytes
from nodes.python.config import load_cluster


def main():
    parser=argparse.ArgumentParser(description='Diagnóstico de lectura, sin instalaciones ni cambios de políticas')
    parser.add_argument('--config')
    parser.add_argument('--output',default='build/environment-final.json')
    parser.add_argument('--ports',type=int,nargs='*',default=[8080,8081,9600,9601,9602,9603,9700,9801,9802,9803])
    args=parser.parse_args()
    report=dict(os=platform.platform(),python=sys.version,executable=sys.executable,cpu=platform.processor(),ram_bytes=memory_bytes(),
                disk_free_bytes=shutil.disk_usage('.').free,tools={},modules={},ports={},browser_visual='PENDING',physical='PENDING')
    for name,command in [('java',['java','-version']),('javac',['javac','-version']),('go',['go','version']),('openssl',['openssl','version'])]:
        try:
            proc=subprocess.run(command,capture_output=True,text=True,encoding='utf-8',errors='replace',timeout=10)
            report['tools'][name]=dict(path=shutil.which(command[0]),exit_code=proc.returncode,version=(proc.stdout+proc.stderr).strip()[:600])
        except (OSError,subprocess.TimeoutExpired) as error:report['tools'][name]=dict(status='PENDING',error=str(error))
    for name in ('numpy','cv2'):
        try:
            proc=subprocess.run([sys.executable,'-X','utf8','-c',f'import {name}; print({name}.__version__)'],capture_output=True,text=True,encoding='utf-8',errors='replace',timeout=15)
            report['modules'][name]=dict(status='PASS' if proc.returncode==0 else 'PENDING',exit_code=proc.returncode,
                version=proc.stdout.strip(),error=proc.stderr.strip()[-800:])
        except (OSError,subprocess.TimeoutExpired) as error:report['modules'][name]=dict(status='PENDING',error=str(error))
    for port in args.ports:
        try:
            with socket.socket() as probe:probe.bind(('127.0.0.1',port))
            report['ports'][str(port)]='FREE_LOOPBACK_ONLY'
        except OSError as error:report['ports'][str(port)]=str(error)
    if args.config:
        try:
            cfg=load_cluster(args.config)
            report['configuration']=dict(status='PASS',cluster=cfg.name,algorithm=cfg.algo,members=len(cfg.members))
        except Exception as error:report['configuration']=dict(status='FAILED',error=str(error))
    try:
        with tempfile.TemporaryFile(dir='.') as probe:probe.write(b'probe');probe.flush()
        report['workspace_write']='PASS'
    except OSError as error:report['workspace_write']=str(error)
    report['browser_binaries']=[p for p in [shutil.which('firefox'),shutil.which('chromium'),shutil.which('google-chrome'),
        r'C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe',r'C:\Program Files\Google\Chrome\Application\chrome.exe'] if p and Path(p).is_file()]
    output=Path(args.output);output.parent.mkdir(parents=True,exist_ok=True)
    atomic_json(output,report)
    print(json.dumps(report,ensure_ascii=False,indent=2))


if __name__=='__main__':main()
