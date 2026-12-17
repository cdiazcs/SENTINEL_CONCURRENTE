import argparse
import base64
import hashlib
import json
import signal
import threading
from pathlib import Path

from consensus.hashgraph.gossip import GossipServer
from .config import load_cameras
from .evidence import EvidenceStore
from .outbox import Outbox
from .processor import VisionEngine
from .recognizer import ModelManager
from .sender import ClusterSender, OutboxSender
from .protocol import seal, unseal, load_token


class VisionServer:
    def __init__(self, cameras, cluster_path, root, token, host='127.0.0.1', port=9700, model=None,
                 pbft_binary=None, pbft_keys=None, cooldown_s=1., laboratory=False, blob_config=None):
        self.token, self.laboratory = token, laboratory
        self.sender = ClusterSender(cluster_path, pbft_binary, pbft_keys)
        cluster = self.sender.client.cluster
        self.cluster, self.algo = cluster.name, cluster.algo
        identity = hashlib.sha256(cluster.dump().encode()).hexdigest()
        self.models = ModelManager(model)
        self.outbox = Outbox(Path(root) / 'outbox', identity)
        self.evidence = EvidenceStore(Path(root) / 'evidence')
        self.engine = VisionEngine(cameras, self.models, self.outbox, self.evidence, cooldown_s)
        self.replicator = None
        if blob_config:
            from storage.blobs import Replicator, load_config
            config = load_config(blob_config)
            if config['cluster'] != self.cluster:
                raise ValueError('repositorios de otro clúster')
            self.replicator = Replicator(Path(root)/'replication', self.evidence, config)
        self.dispatcher = OutboxSender(self.outbox, self.sender, self.replicator)
        self.server = GossipServer(host, port, self.handle)

    def snapshot(self):
        return dict(self.engine.snapshot(), cluster=self.cluster, algo=self.algo,
                    health='failed' if self.dispatcher.failure else 'ok', sender_error=self.dispatcher.failure,
                    evidence_policy=self.replicator.config['mode'] if self.replicator else 'local-only',
                    controllable=self.laboratory)

    def handle(self, envelope):
        message = unseal(envelope, self.token)
        if message.get('service') != 'vision':
            raise ValueError('servicio incorrecto')
        reply = dict(request_id=message['request_id'], service='vision')
        try:
            kind = message['kind']
            if kind in ('VISION_STATUS', 'HEARTBEAT'):
                reply.update(kind='VISION_STATUS', status=self.snapshot())
            elif kind == 'LIVE_FRAME':
                reply.update(kind='LIVE_FRAME', live=self.engine.live(message['camera']))
            elif kind == 'SOURCE_SET' and self.laboratory:
                self.engine.manager.set_enabled(message['camera'], message['enabled'])
                reply.update(kind='OK')
            elif kind == 'OUTBOX_RETRY' and self.laboratory:
                self.outbox.retry(message['eid'])
                reply.update(kind='OK')
            elif kind == 'MODEL_RELOAD':
                reply.update(kind='MODEL_RELOAD', loaded=self.models.reload())
            elif kind in ('EVIDENCE_INFO', 'EVIDENCE_GET'):
                sha = message['sha256']
                if not self.outbox.authorized_evidence(sha):
                    raise ValueError('evidencia sin evento confirmado autorizado')
                data, mime = self.evidence.get(sha)
                reply.update(kind=kind, sha256=sha, size=len(data), content_type=mime, replicated=False,
                             cluster=self.cluster, algo=self.algo)
                if kind == 'EVIDENCE_GET':
                    index = message['index']
                    if type(index) is not int or not 0 <= index < (len(data)+23999)//24000:
                        raise ValueError('índice de fragmento inválido')
                    chunk = data[index*24000:(index+1)*24000]
                    reply.update(index=index, total=(len(data)+23999)//24000, data=base64.b64encode(chunk).decode(),
                                 chunk_sha256=hashlib.sha256(chunk).hexdigest())
            else:
                raise ValueError('operación no autorizada')
        except (KeyError, ValueError, FileNotFoundError) as error:
            reply.update(kind='ERROR', error=str(error)[:200])
        return seal(reply, self.token)

    def start(self):
        self.server.start()
        self.dispatcher.start()
        self.engine.start()

    def stop(self):
        self.engine.stop()
        self.dispatcher.stop()
        self.server.stop()
        self.outbox.close()
        if self.replicator:
            self.replicator.close()


def main():
    parser = argparse.ArgumentParser(description='Visión concurrente SENTINEL-D')
    parser.add_argument('--cameras', default='config/cameras-synthetic.example.json')
    parser.add_argument('--cluster', default='data/raft-local/cluster.conf')
    parser.add_argument('--data', default='data/vision-raft')
    parser.add_argument('--token-file', default='data/vision.token')
    parser.add_argument('--model')
    parser.add_argument('--model-remote')
    parser.add_argument('--training-token', default='data/training.token')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=9700)
    parser.add_argument('--cooldown', type=float, default=1.)
    parser.add_argument('--pbft-binary')
    parser.add_argument('--pbft-keys')
    parser.add_argument('--lab', action='store_true', help='permite encender y apagar cámaras desde la web')
    parser.add_argument('--start-paused', action='store_true', help='inicia con las cámaras apagadas')
    parser.add_argument('--blob-config')
    args = parser.parse_args()
    if args.model_remote:
        from .model_transfer import download_model
        download_model(args.model_remote, load_token(args.training_token))
    server = VisionServer(load_cameras(args.cameras), args.cluster, args.data, load_token(args.token_file),
                          args.host, args.port, args.model, args.pbft_binary, args.pbft_keys, args.cooldown, args.lab, args.blob_config)
    if args.start_paused:
        for camera in server.engine.manager.cameras:
            server.engine.manager.set_enabled(camera['id'], False)
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda signum, frame: stop.set())
    signal.signal(signal.SIGTERM, lambda signum, frame: stop.set())
    try:
        server.start()
        while not stop.wait(2):
            status = server.snapshot()
            print(json.dumps({k:v for k,v in status.items() if k != 'outbox'}), flush=True)
    finally:
        server.stop()


if __name__ == '__main__':
    main()
