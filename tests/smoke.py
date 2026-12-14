import argparse
import socket
import struct
from concurrent.futures import ThreadPoolExecutor

def exact(s,n):
    b=bytearray()
    while len(b)<n:
        c=s.recv(n-len(b))
        if not c: raise EOFError('Conexión cerrada')
        b.extend(c)
    return bytes(b)

def check(target):
    host,port=target.rsplit(':',1)
    with socket.create_connection((host,int(port)),timeout=5) as s:
        for request,expected in [('PING','PONG'),('ECHO Hola UNI ñ','ECHO Hola UNI ñ'),('BAD','ERROR UNKNOWN_COMMAND')]:
            b=request.encode('utf-8'); frame=struct.pack('!I',len(b))+b
            # Envío fragmentado para verificar framing TCP.
            s.sendall(frame[:2]); s.sendall(frame[2:])
            n=struct.unpack('!I',exact(s,4))[0]
            if not 1<=n<=65536: raise ValueError('Longitud inválida')
            actual=exact(s,n).decode('utf-8')
            if actual!=expected: raise AssertionError((target,actual,expected))
    return target

if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('--targets',nargs='+',default=['127.0.0.1:9101','127.0.0.1:9102','127.0.0.1:9103']); a=p.parse_args()
    with ThreadPoolExecutor(max_workers=16) as pool:
        results=list(pool.map(check,a.targets*8))
    for t in a.targets: print(t,'OK (8 conexiones, 24 solicitudes)')
    print(f'PASS: {len(results)} conexiones')
