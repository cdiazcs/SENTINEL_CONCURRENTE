import base64
import csv
import hashlib
import hmac
import io
import json
import threading
from collections import OrderedDict
from pathlib import Path
from urllib.parse import parse_qs

from nodes.python import protocol_v02 as p
from nodes.python import transport as t


class EvidenceReferences:
    def __init__(self,capacity=10000):
        self.capacity,self.items,self.lock=capacity,OrderedDict(),threading.Lock()

    def add(self,key):
        with self.lock:
            self.items[key]=None
            self.items.move_to_end(key)
            if len(self.items)>self.capacity:self.items.popitem(last=False)

    def __contains__(self,key):
        with self.lock:return key in self.items


class Features:
    def __init__(self, app):
        self.app=app
        self.vision_address,self.vision_token=None,None
        self.access_token=None
        self.lab_root='data/dashboard-lab'
        self.pbft_binary,self.pbft_keys=None,None
        self.config_paths={}
        self.labs={}
        self.pbft_senders={}
        self.lock=threading.Lock()
        self.benchmarks=[]
        self.evidence_refs=EvidenceReferences()
        self.blob_config=None

    def authorized(self,handler):
        token=handler.headers.get('X-Lab-Token','')
        return self.access_token is None or hmac.compare_digest(token,self.access_token)

    def vision(self):
        if not self.vision_address:
            return dict(configured=False)
        from ai.vision.protocol import call,request
        response=call(self.vision_address,request('VISION_STATUS'),self.vision_token,timeout=2)
        status=response['status']
        return dict(status,configured=True,camera_count=status['configured'],available=True)

    def live(self,camera):
        # El nombre sale del registro local; visión y consenso solo manejan el identificador.
        if not self.vision_address:
            return dict(available=False)
        from ai.vision.protocol import call,request
        from client.server import participant_names
        live=call(self.vision_address,request('LIVE_FRAME',camera=camera),self.vision_token,timeout=2)['live']
        names=participant_names()
        for face in live.get('faces',[]):face['name']=names.get(face['pid']) or None
        return live

    def set_camera(self,handler,data):
        if not isinstance(data,dict) or set(data)!={'camera','enabled'} or type(data['enabled']) is not bool or not p.is_id(data['camera']):
            raise ValueError('se espera camera y enabled')
        if not self.vision_address:
            handler.error(409,'no hay un servidor de visión configurado');return
        from ai.vision.protocol import call,request
        try:
            call(self.vision_address,request('SOURCE_SET',camera=data['camera'],enabled=data['enabled']),self.vision_token)
        except (OSError,t.TransportError):
            handler.error(502,'el servidor de visión no respondió');return
        handler.send_json(200,dict(camera=data['camera'],enabled=data['enabled']))

    def load_benchmarks(self,paths):
        reports=[]
        for raw in paths:
            path=Path(raw)
            if not path.is_file() or path.stat().st_size>2*1024*1024:
                raise ValueError('CSV de resultados ausente o excesivo')
            with path.open(encoding='utf-8-sig',newline='') as source:
                reader=csv.DictReader(source)
                rows=[]
                for index,row in enumerate(reader):
                    if index>=200:
                        break
                    rows.append(row)
            reports.append(dict(name=path.name,rows=rows,preliminary=True))
        self.benchmarks=reports

    def _params(self,query,allowed):
        values=parse_qs(query,keep_blank_values=True,strict_parsing=bool(query),max_num_fields=10)
        if not set(values)<=set(allowed) or any(len(value)!=1 for value in values.values()):
            raise ValueError('parámetros inválidos')
        return {key:value[0] for key,value in values.items()}

    def lab(self,cluster):
        if cluster.cluster.name not in self.config_paths:
            raise ValueError('configuración del laboratorio ausente')
        with self.lock:
            if cluster.cluster.name not in self.labs:
                from .laboratory import Laboratory
                self.labs[cluster.cluster.name]=Laboratory(cluster.cluster,self.config_paths[cluster.cluster.name],self.lab_root,
                                                           self.pbft_binary,self.pbft_keys)
            return self.labs[cluster.cluster.name]

    def verified_submit(self,cluster,event,rid):
        result=dict(eid=event.eid,rid=rid,hash=event.sha256(),outcome='error',index=None,attempts=1,
                    detail='verificador PBFT no configurado; no se confirma')
        if not self.pbft_binary or not self.pbft_keys:
            return result
        with self.lock:
            if cluster.cluster.name not in self.pbft_senders:
                from ai.vision.sender import ClusterSender
                self.pbft_senders[cluster.cluster.name]=ClusterSender(self.config_paths[cluster.cluster.name],self.pbft_binary,self.pbft_keys)
            sender=self.pbft_senders[cluster.cluster.name]
        return dict(result,**sender.submit(event,rid))

    def get(self,handler,path,query):
        if path not in ('/api/vision','/api/vision/live','/api/lab/status','/api/benchmarks') and not path.startswith('/api/evidence/'):
            return False
        try:
            if path=='/api/benchmarks':
                if query:raise ValueError('la consulta no admite parámetros')
                handler.send_json(200,dict(reports=self.benchmarks,scope='resultados preliminares de metodologías diferentes'))
                return True
            params=self._params(query,('cluster','camera') if path=='/api/vision/live' else ('cluster','content'))
            cluster=self.app.pick(params.get('cluster'))
            if cluster is None:raise ValueError('clúster no autorizado')
            if path=='/api/vision':
                status=self.vision()
                if status.get('configured'):
                    status['matches_cluster']=status.get('cluster')==cluster.cluster.name and status.get('algo')==cluster.algo
                handler.send_json(200,status)
            elif path=='/api/vision/live':
                handler.send_json(200,self.live(params.get('camera','')))
            elif path=='/api/lab/status':
                lab=self.labs.get(cluster.cluster.name)
                handler.send_json(200,dict(enabled=self.app.demo,cluster=cluster.cluster.name,
                                          outbox=lab.outbox.snapshot(30) if lab else None))
            else:
                self.evidence(handler,path.split('/')[-1],params,cluster)
        except (ValueError,KeyError,p.ProtocolError) as error:
            handler.error(400,str(error)[:200])
        except FileNotFoundError:
            handler.send_json(404,dict(available=False,status='not_available',replicated=False))
        except (OSError,t.TransportError):
            handler.send_json(502,dict(available=False,status='source_unavailable'))
        return True

    def evidence(self,handler,sha,params,cluster):
        from ai.vision.evidence import SHA,MAX_BYTES,content_type,EvidenceStore
        if not SHA.fullmatch(sha):raise ValueError('hash de evidencia inválido')
        want_content=params.get('content')=='1'
        if 'content' in params and params['content']!='1':raise ValueError('opción de contenido inválida')
        if self.blob_config:
            if cluster.cluster.name != self.blob_config['cluster'] or (cluster.cluster.name,sha) not in self.evidence_refs:
                handler.error(403,'evidencia sin registro confirmado consultado');return
            from storage.blobs import fetch
            data,mime,origin=fetch(self.blob_config,sha)
            if not want_content:
                handler.send_json(200,dict(sha256=sha,available=True,status='verified_repository',replicated=None,
                                          bytes=len(data),content_type=mime,origin=origin));return
            handler._headers(200,mime,len(data))
            handler.wfile.write(data)
            return
        if self.vision_address:
            from ai.vision.protocol import call,request
            try:
                info=call(self.vision_address,request('EVIDENCE_INFO',sha256=sha),self.vision_token)
            except ValueError as error:
                message=str(error)
                if 'corrupta' in message:
                    handler.send_json(422,dict(available=False,status='integrity_error'));return
                handler.send_json(404,dict(available=False,status='not_available',replicated=False));return
            if info.get('cluster')!=cluster.cluster.name or info.get('algo')!=cluster.algo:
                handler.error(403,'evidencia de otro clúster');return
            if not 1<=info['size']<=MAX_BYTES:raise ValueError('evidencia excesiva')
            if not want_content:
                handler.send_json(200,dict(sha256=sha,available=True,status='available_at_vision',replicated=False,
                                          content_type=info['content_type'],bytes=info['size']));return
            data=bytearray()
            for index in range((info['size']+23999)//24000):
                chunk=call(self.vision_address,request('EVIDENCE_GET',sha256=sha,index=index),self.vision_token)
                raw=base64.b64decode(chunk['data'],validate=True)
                if chunk['sha256']!=sha or chunk['index']!=index or chunk['size']!=info['size'] or len(raw)>24000:
                    raise ValueError('fragmento de evidencia incompatible')
                if hashlib.sha256(raw).hexdigest()!=chunk['chunk_sha256']:raise ValueError('fragmento corrupto')
                data.extend(raw)
            data=bytes(data)
            if len(data)!=info['size'] or hashlib.sha256(data).hexdigest()!=sha:
                handler.send_json(422,dict(available=False,status='integrity_error'));return
            mime=content_type(data)
            if mime!=info['content_type']:raise ValueError('tipo de evidencia incompatible')
        else:
            if not want_content:
                handler.send_json(200,dict(sha256=sha,available=self.app.evidence_available(sha),replicated=False));return
            if (cluster.cluster.name,sha) not in self.evidence_refs:
                handler.error(403,'evidencia sin registro confirmado consultado');return
            if not self.app.evidence_dir:raise FileNotFoundError(sha)
            try:
                data,mime=EvidenceStore(self.app.evidence_dir).get(sha)
            except ValueError:
                handler.send_json(422,dict(available=False,status='integrity_error'));return
        handler._headers(200,mime,len(data))
        handler.wfile.write(data)

    def post_event(self,handler,data):
        if not self.app.demo:
            handler.error(403,'laboratorio deshabilitado');return
        allowed={'cluster','src','etype','eid','payload','rid','ts'}
        if not isinstance(data,dict) or set(data)-allowed:raise ValueError('campos de laboratorio inválidos')
        cluster=self.app.pick(data.get('cluster'))
        if cluster is None:raise ValueError('clúster no autorizado')
        if not data.get('etype','').startswith('synthetic.'):
            raise ValueError('solo eventos sintéticos explícitos')
        if type(data.get('ts')) is not int or not isinstance(data.get('payload'),dict):
            raise ValueError('timestamp o payload inválido')
        event=p.Event(data['eid'],data['src'],data['ts'],data['etype'],dict(data['payload'],demo='true'))
        if not p.is_id(data.get('rid')):raise ValueError('rid inválido')
        handler.send_json(202,self.lab(cluster).submit(event,data['rid']))

    def close(self):
        for lab in self.labs.values():lab.close()
        for sender in self.pbft_senders.values():sender.close()
