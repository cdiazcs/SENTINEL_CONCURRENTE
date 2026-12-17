import csv
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from ai.training.manifest import create_fixture
from ai.training.pipeline import train
from tests.integration.test_dashboard_raft import RaftCluster, wait_until
from tests.integration.test_vision import VisionProcess


def main():
    root=Path('build')/('vision-benchmark-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S'))
    root.mkdir(parents=True)
    os.environ['SENTINEL_DATA_DIR']=str(root.resolve())
    create_fixture(root/'dataset');train(root/'dataset')
    cluster=RaftCluster()
    reports=[]
    try:
        for i in range(3):cluster.start(i)
        if not wait_until(lambda:cluster.leader()>=0,15):raise RuntimeError('sin líder Raft')
        for sources in (1,2,3):
            vision=VisionProcess(root/str(sources),cluster.conf,count=sources)
            start=time.monotonic()
            try:
                vision.start()
                time.sleep(3)
                vision.freeze()
                if not wait_until(lambda:vision.status()['outbox']['pending']==0,60):raise RuntimeError('timeout de outbox')
                state=vision.status()
                elapsed=time.monotonic()-start
                report=dict(source_kind='synthetic',sources=sources,algorithm='raft',nodes=3,platform='Windows',
                            capture_window_s=3,total_s=elapsed,captured=state['frames_captured'],processed=state['frames_processed'],
                            discarded=state['frames_discarded'],capture_fps=state['capture_fps'],processing_fps=state['processing_fps'],
                            latency_mean_ms=sum(c['latency_sum_ms'] for c in state['cameras'])/max(1,state['frames_processed']),
                            generated=state['outbox']['total'],committed=state['outbox']['counts']['COMMITTED'],
                            pending=state['outbox']['pending'],errors=sum(c['errors']+c['processing_errors'] for c in state['cameras']),status='PASS')
                reports.append(report)
            finally:vision.stop()
        (root/'results.json').write_text(json.dumps(reports,indent=2))
        with (root/'results.csv').open('w',newline='') as output:
            writer=csv.DictWriter(output,fieldnames=list(reports[0]));writer.writeheader();writer.writerows(reports)
        print(json.dumps(dict(directory=str(root),results=reports),indent=2))
    finally:cluster.close()


if __name__=='__main__':main()
