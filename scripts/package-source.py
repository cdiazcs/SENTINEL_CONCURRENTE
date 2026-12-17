import argparse
import hashlib
import json
import os
import re
import sys
import zipfile
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from benchmark.experiment import atomic_json

EXCLUDED={'.git','.codex','.agents','.aws','.venv','venv','build','data','__pycache__','node_modules','.idea','.vscode','.pytest_cache','.mypy_cache','target'}
SUFFIXES={'.py','.java','.go','.mod','.sum','.js','.html','.css','.svg','.webmanifest','.conf','.sh','.ps1','.md','.json','.txt','.yml','.yaml'}
PRIVATE=re.compile(rb'-----BEGIN (?:RSA |EC |OPENSSH |DSA |ENCRYPTED )?PRIVATE KEY-----')


def inventory():
    entries=[];findings=[]
    for directory,dirs,files in os.walk(ROOT,followlinks=False):
        dirs[:]=sorted(d for d in dirs if d not in EXCLUDED and not d.startswith('.') and not (Path(directory)/d).is_symlink())
        for name in sorted(files):
            path=Path(directory)/name;relative=path.relative_to(ROOT)
            if path.is_symlink() or not path.resolve().is_relative_to(ROOT):continue
            if path.suffix.lower() not in SUFFIXES and name not in ('.gitignore','go.mod','go.sum'):continue
            if name.startswith('.') and name!='.gitignore':continue
            if '.local.' in name or name=='local.conf' or 'token' in name.lower() or name.endswith(('.key','.pem')):continue
            if path.suffix=='.conf' and 'config' in relative.parts and '.example.' not in name:continue
            if path.suffix=='.json' and 'config' in relative.parts and '.example.' not in name:continue
            raw=path.read_bytes()
            if PRIVATE.search(raw):
                findings.append(dict(path=relative.as_posix(),kind='PRIVATE_KEY'));continue
            entries.append(dict(path=relative.as_posix(),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest()))
    return dict(product='SENTINEL-D',entries=entries,total_bytes=sum(e['bytes'] for e in entries),findings=findings,
                note='Incluye fuentes untracked presentes. No contiene build, datos, fotos, modelos, tokens ni claves privadas; revisar manifiesto antes de crear ZIP.')


def main():
    parser=argparse.ArgumentParser(description='Inventario revisable y empaquetado sin depender de Git')
    parser.add_argument('--manifest',default='build/package-manifest.json')
    parser.add_argument('--write-zip')
    args=parser.parse_args()
    current=inventory();manifest=Path(args.manifest)
    manifest.parent.mkdir(parents=True,exist_ok=True)
    if args.write_zip:
        previous=json.loads(manifest.read_text(encoding='utf-8'))
        if previous['entries']!=current['entries'] or previous.get('findings') or current['findings']:
            raise ValueError('inventario cambió o contiene hallazgos; regenerar y revisar el manifiesto')
        output=Path(args.write_zip)
        if output.exists():raise FileExistsError('no se sobrescribe un ZIP')
        output.parent.mkdir(parents=True,exist_ok=True)
        with zipfile.ZipFile(output,'x',compression=zipfile.ZIP_DEFLATED) as archive:
            for entry in current['entries']:
                data=(ROOT/entry['path']).read_bytes()
                if hashlib.sha256(data).hexdigest()!=entry['sha256']:raise ValueError('archivo cambió durante empaquetado')
                archive.writestr('SENTINEL-D/'+entry['path'],data)
        print(json.dumps(dict(zip=str(output),files=len(current['entries']),bytes=output.stat().st_size)))
    else:
        atomic_json(manifest,current)
        print(json.dumps(dict(manifest=str(manifest),files=len(current['entries']),bytes=current['total_bytes'],findings=current['findings'])))
    return 1 if current['findings'] else 0


if __name__=='__main__':raise SystemExit(main())
