import argparse
import ipaddress
import json
import secrets
from pathlib import Path


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--deployment',default='config/laboratory-three-laptops.example.json')
    parser.add_argument('--output',default='data/deployment')
    for index in (1,2,3):parser.add_argument('--ip-laptop'+str(index))
    args=parser.parse_args()
    cfg=json.loads(Path(args.deployment).read_text(encoding='utf-8'))
    for index in (1,2,3):
        replacement=getattr(args,'ip_laptop'+str(index))
        if replacement:cfg['laptops']['laptop'+str(index)]=str(ipaddress.ip_address(replacement))
    hosts=[str(ipaddress.ip_address(cfg['laptops']['laptop'+str(i)])) for i in (1,2,3)]
    root=Path(args.output)
    outputs=[root/(algo+'.conf') for algo in ('raft','multipaxos','pbft','hashgraph')]
    outputs += [root/(algo+'-blobs.json') for algo in ('raft','multipaxos','pbft','hashgraph')]+[root/'deployment.json']
    if any(path.exists() for path in outputs):raise FileExistsError('no se sobrescribe una configuración existente')
    root.mkdir(parents=True,exist_ok=True)
    for algo,prefix,base,count,language in [('raft','r',9200,3,'java'),('multipaxos','p',9300,3,'java'),
                                           ('pbft','b',9400,4,'go'),('hashgraph','h',9500,4,'python')]:
        ids=[prefix+str(i+1) for i in range(count)]
        lines=['cluster.name=lab-'+algo,'cluster.algo='+algo,'cluster.members='+','.join(ids)]
        for index,mid in enumerate(ids):
            host=hosts[index] if index<3 else hosts[2]
            lines += [f'node.{mid}.host={host}',f'node.{mid}.port={base+index+1}',
                      f'node.{mid}.lang={language}',f'node.{mid}.data_dir=data/lab-{algo}/{mid}']
        (root/(algo+'.conf')).write_text('\n'.join(lines)+'\n',encoding='utf-8')
        repositories=[dict(id='e'+str(i),address=hosts[i-1]+':'+str(9800+i),domain='laptop'+str(i)) for i in (1,2,3)]
        (root/(algo+'-blobs.json')).write_text(json.dumps(dict(cluster='lab-'+algo,mode='physical',physical_verified=False,copies=2,
             token_file='blob.token',repositories=repositories),indent=2),encoding='utf-8')
    cfg['services']['dashboard_alt']=dict(laptop='laptop3',port=8081)
    cfg['repositories']=[dict(id='e'+str(i),laptop='laptop'+str(i),port=9800+i) for i in (1,2,3)]
    (root/'deployment.json').write_text(json.dumps(cfg,indent=2),encoding='utf-8')
    for name in ('blob.token','vision.token','training.token','dashboard.token'):
        path=root/name
        if not path.exists():
            with path.open('x') as output:output.write(secrets.token_hex(32))
            if __import__('os').name!='nt':path.chmod(0o600)
    print(json.dumps({'configs':[str(path) for path in outputs], 'services':{name:cfg['laptops'][value['laptop']]+':'+str(value['port']) for name,value in cfg['services'].items()}}))


if __name__=='__main__':main()
