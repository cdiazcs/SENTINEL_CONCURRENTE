from pathlib import Path
from ai.vision.outbox import Outbox
from ai.vision.sender import ClusterSender, OutboxSender


class Laboratory:
    def __init__(self, cluster, config_path, root, pbft_binary=None, pbft_keys=None):
        import hashlib
        self.sender=ClusterSender(config_path,pbft_binary,pbft_keys)
        self.outbox=Outbox(Path(root)/cluster.name,hashlib.sha256(cluster.dump().encode()).hexdigest())
        self.dispatcher=OutboxSender(self.outbox,self.sender)
        self.dispatcher.start()

    def submit(self,event,rid):
        self.outbox.enqueue(event,rid)
        return dict(eid=event.eid,rid=rid,state='PENDING',hash=event.sha256())

    def close(self):
        self.dispatcher.stop()
        self.outbox.close()
