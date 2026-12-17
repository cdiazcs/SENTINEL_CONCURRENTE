import argparse, json
from .dataset import make_synthetic_dataset, count_images
from .participants import register_participant, list_participants, authorize_participant
from .train_sequential import train_sequential
from .train_parallel import train_parallel
from .model_store import list_versions, load_model

def main():
    p = argparse.ArgumentParser(description="SENTINEL-D training CLI (I1)")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init-synth", help="Crear dataset sintético temporal")
    sub.add_parser("list-participants")
    sub.add_parser("list-models")
    reg = sub.add_parser("register")
    reg.add_argument("name")
    auth = sub.add_parser("authorize")
    auth.add_argument("pid")
    auth.add_argument("--revoke", action="store_true")
    seq = sub.add_parser("train-sequential")
    seq.add_argument("--epochs", type=int, default=30)
    seq.add_argument("--lr", type=float, default=0.5)
    par = sub.add_parser("train-parallel")
    par.add_argument("--workers", type=int, default=3)
    par.add_argument("--epochs", type=int, default=30)
    par.add_argument("--lr", type=float, default=0.5)
    sub.add_parser("count")
    reload_p = sub.add_parser("reload")
    reload_p.add_argument("version")

    args = p.parse_args()
    if args.cmd == "init-synth":
        d = make_synthetic_dataset()
        print(json.dumps({"dataset": d, "images": count_images()}, indent=2))
    elif args.cmd == "list-participants":
        print(json.dumps(list_participants(), indent=2, ensure_ascii=False))
    elif args.cmd == "register":
        print(json.dumps(register_participant(args.name), indent=2, ensure_ascii=False))
    elif args.cmd == "authorize":
        print(json.dumps(authorize_participant(args.pid, not args.revoke), indent=2))
    elif args.cmd == "list-models":
        print(json.dumps(list_versions(), indent=2))
    elif args.cmd == "count":
        print(json.dumps({"images": count_images(), "authorized_images": count_images(authorized_only=True)}, indent=2))
    elif args.cmd == "train-sequential":
        metrics, meta = train_sequential(epochs=args.epochs, lr=args.lr)
        print(json.dumps({"metrics": metrics, "meta": meta}, indent=2))
    elif args.cmd == "train-parallel":
        metrics, meta = train_parallel(workers=args.workers, epochs=args.epochs, lr=args.lr)
        print(json.dumps({"metrics": metrics, "meta": meta}, indent=2))
    elif args.cmd == "reload":
        W, b, meta = load_model(args.version)
        print(json.dumps({"loaded": args.version, "W_shape": list(W.shape),
                          "metrics": meta["metrics"], "labels": meta["labels"]}, indent=2))

if __name__ == "__main__":
    main()