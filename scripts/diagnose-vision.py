import argparse
import importlib.util
import json
import os
import platform
import struct
import subprocess
import sys
from datetime import datetime,timezone
from pathlib import Path


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--output',default='build/vision-environment.json')
    args=parser.parse_args()
    report=dict(time=datetime.now(timezone.utc).isoformat(),python=sys.version,executable=sys.executable,
                bits=struct.calcsize('P')*8,platform=platform.platform(),modules={})
    for module in ('numpy','cv2'):
        spec=importlib.util.find_spec(module)
        result=subprocess.run([sys.executable,'-c',f'import {module};print({module}.__version__);print({module}.__file__)'],
                              capture_output=True,text=True,timeout=20)
        report['modules'][module]=dict(origin=spec.origin if spec else None,exit=result.returncode,
                                      stdout=result.stdout.strip(),stderr=result.stderr.strip())
    config=Path('.venv/pyvenv.cfg')
    report['legacy_virtualenv']=config.read_text() if config.exists() else None
    path=Path(args.output)
    path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(report,indent=2,ensure_ascii=False),encoding='utf-8')
    print(json.dumps(report,indent=2,ensure_ascii=False))
    return 0 if all(value['exit']==0 for value in report['modules'].values()) else 4


if __name__=='__main__':raise SystemExit(main())
