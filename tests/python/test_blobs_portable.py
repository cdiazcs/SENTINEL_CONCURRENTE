import random
import struct
import tempfile
import unittest
import zlib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from ai.vision.evidence import EvidenceStore
from storage.blobs import BlobServer,Replicator,fetch
from tests.integration.procs import free_port


class PortableBlobs(unittest.TestCase):
    def test_two_uploaders_same_large_blob_tcp_without_numpy(self):
        def chunk(kind,raw):
            return struct.pack('!I',len(raw))+kind+raw+struct.pack('!I',zlib.crc32(kind+raw)&0xffffffff)
        pixels=random.Random(7).randbytes(512*512)
        scan=b''.join(b'\x00'+pixels[y*512:(y+1)*512] for y in range(512))
        data=b'\x89PNG\r\n\x1a\n'+chunk(b'IHDR',struct.pack('!IIBBBBB',512,512,8,0,0,0,0))+chunk(b'IDAT',zlib.compress(scan))+chunk(b'IEND',b'')
        with tempfile.TemporaryDirectory(prefix='sentinel-portable-blobs-') as folder:
            root=Path(folder)
            config=dict(cluster='portable',mode='local-demo',copies=2,token='portable-token-'+'x'*64,
                repositories=[dict(id='e'+str(i),address='127.0.0.1:'+str(free_port()),domain='one-host') for i in range(3)])
            servers=[];replicators=[]
            try:
                for repo in config['repositories']:
                    server=BlobServer(root/repo['id'],config,repo['id']);servers.append(server);server.start()
                source=EvidenceStore(root/'source');sha=source.put(data)['sha256']
                replicators=[Replicator(root/('q'+str(i)),source,config) for i in range(2)]
                with ThreadPoolExecutor(2) as pool:
                    futures=[pool.submit(rep.ensure,sha) for rep in replicators]
                    results=[f.result(timeout=15) for f in futures]
                self.assertTrue(all(r['policy_met'] and r['logical_copies']==3 and not r['replicated'] for r in results))
                self.assertEqual(data,fetch(config,sha)[0])
                self.assertEqual(3,sum(1 for server in servers if server.store.get(sha)[0]==data))
            finally:
                for rep in replicators:rep.close()
                for server in servers:server.close()


if __name__=='__main__':unittest.main()
