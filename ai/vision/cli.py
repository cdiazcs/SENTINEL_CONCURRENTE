import argparse, json, sys
from .events import list_events, to_protocol_event
from .sender import send_message, submit_event, TransportError, UnknownOutcome
from nodes.python import protocol_v02 as proto

def main():
    if len(sys.argv)>1 and sys.argv[1]=='serve':
        del sys.argv[1]
        from .server import main as serve
        return serve()
    p = argparse.ArgumentParser(description="SENTINEL-D vision CLI (I1)")
    sub = p.add_subparsers(dest="cmd", required=True)

    run = sub.add_parser("run", help="Procesar cámaras concurrentemente")
    run.add_argument("--version", required=True, help="Versión del modelo en data/models/<version>")
    run.add_argument("--duration", type=float, default=3.0)
    run.add_argument("--fps", type=float, default=5.0)
    run.add_argument("--cam1", default="sim:0")
    run.add_argument("--cam2", default="sim:1")
    run.add_argument("--cam3", default="sim:2")
    run.add_argument("--min-conf", type=float, default=0.3)

    sub.add_parser("list-events")

    send = sub.add_parser("send-test", help="Enviar un mensaje v0.1 de prueba por TCP")
    send.add_argument("--host", default="127.0.0.1")
    send.add_argument("--port", type=int, default=9101)
    send.add_argument("--msg", default="ECHO hola-vision")

    sub_ev = sub.add_parser("submit-events", help="Enviar los últimos eventos locales a un nodo (v0.2 SUBMIT_EVENT)")
    sub_ev.add_argument("--target", default="127.0.0.1:9101")
    sub_ev.add_argument("--limit", type=int, default=3)

    for command in ('status','pause','resume','reload-model','retry'):
        action=sub.add_parser(command)
        action.add_argument('--target',default='127.0.0.1:9700')
        action.add_argument('--token-file',default='data/vision.token')
        if command in ('pause','resume'):
            action.add_argument('--camera',required=True)
        if command=='retry':
            action.add_argument('--eid',required=True)
    args = p.parse_args()

    if args.cmd in ('status','pause','resume','reload-model','retry'):
        from .protocol import call,request,load_token
        if args.cmd=='status':message=request('VISION_STATUS')
        elif args.cmd=='reload-model':message=request('MODEL_RELOAD')
        elif args.cmd=='retry':message=request('OUTBOX_RETRY',eid=args.eid)
        else:message=request('SOURCE_SET',camera=args.camera,enabled=args.cmd=='resume')
        print(json.dumps(call(args.target,message,load_token(args.token_file)),indent=2,ensure_ascii=False))
    elif args.cmd == "run":
        from .processor import VisionProcessor
        from .recognizer import Recognizer
        rec = Recognizer(args.version)
        cameras = {"cam1": args.cam1, "cam2": args.cam2, "cam3": args.cam3}
        proc = VisionProcessor(cameras, rec, min_confidence=args.min_conf)
        events = proc.run(duration_s=args.duration, fps=args.fps)
        print(json.dumps({"events": len(events), "sample": events[:3]}, indent=2, ensure_ascii=False))
    elif args.cmd == "list-events":
        print(json.dumps(list_events(), indent=2, ensure_ascii=False))
    elif args.cmd == "send-test":
        try:
            print(send_message(args.host, args.port, args.msg))
        except TransportError as e:
            print("FALLO " + str(e), file=sys.stderr)
            return 1
    elif args.cmd == "submit-events":
        # Hoy un nodo standalone responde ERROR NOT_IMPLEMENTED: no hay consenso ni registro replicado.
        for record in list_events(args.limit):
            if "eid" not in record:
                continue  # registro anterior al esquema con eid/ts_ms
            ev = to_protocol_event(record)
            try:
                reply = submit_event(args.target, ev)
                print(ev.eid, "->", proto.encode(reply))
            except (TransportError, UnknownOutcome) as e:
                print(ev.eid, "FALLO", e, file=sys.stderr)
                return 1
    return 0

if __name__ == "__main__":
    sys.exit(main())
