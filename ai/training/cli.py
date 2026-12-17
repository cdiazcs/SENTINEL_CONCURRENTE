import argparse, json
from .participants import register_participant, list_participants, authorize_participant, rename_participant
from .model_store import list_versions, load_model

def main():
    p = argparse.ArgumentParser(description="SENTINEL-D training CLI (I1)")
    sub = p.add_subparsers(dest="cmd", required=True)

    sub.add_parser("init-synth", help="Crear dataset sintético temporal")
    sub.add_parser("list-participants")
    sub.add_parser("list-models")
    reg = sub.add_parser("register")
    reg.add_argument("name")
    ren = sub.add_parser("rename")
    ren.add_argument("pid")
    ren.add_argument("name")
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
    train = sub.add_parser("train")
    train.add_argument("--dataset", required=True)
    train.add_argument("--mode", choices=("sequential", "concurrent", "distributed"), default="sequential")
    train.add_argument("--workers", type=int, default=1)
    train.add_argument("--endpoints", nargs="*", default=[])
    train.add_argument("--token-file", default="data/training.token")
    train.add_argument("--epochs", type=int, default=30)
    for command in ("init-fixture", "manifest"):
        item = sub.add_parser(command)
        item.add_argument("--dataset", required=True)
    token = sub.add_parser("init-token")
    token.add_argument("--path", default="data/training.token")
    status = sub.add_parser("status")
    status.add_argument("--coordinator", default="127.0.0.1:9600")
    status.add_argument("--token-file", default="data/training.token")
    job = sub.add_parser("submit-job")
    job.add_argument("--coordinator", default="127.0.0.1:9600")
    job.add_argument("--token-file", default="data/training.token")
    job.add_argument("--mode", choices=("sequential", "concurrent", "distributed"), default="distributed")
    job.add_argument("--workers", type=int, default=3)
    verify = sub.add_parser("verify-model")
    evaluate = sub.add_parser("evaluate")
    evaluate.add_argument("--dataset", required=True)
    evaluate.add_argument("--version")
    sub.add_parser("count")
    reload_p = sub.add_parser("reload")
    reload_p.add_argument("version")

    args = p.parse_args()
    if args.cmd in ("init-fixture", "manifest"):
        from .manifest import create_fixture, build_manifest
        manifest = (create_fixture if args.cmd == "init-fixture" else build_manifest)(args.dataset)
        print(json.dumps({"kind": manifest["kind"], "samples": len(manifest["samples"])}))
    elif args.cmd == "init-token":
        import os, secrets
        from pathlib import Path
        path = Path(args.path)
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("x") as output:
            output.write(secrets.token_hex(32))
        if os.name != "nt":
            path.chmod(0o600)
        print("Token creado: " + str(path))
    elif args.cmd == "train":
        from .pipeline import train
        from .protocol import load_token
        token = load_token(args.token_file) if args.mode == "distributed" else None
        metrics, meta, _ = train(args.dataset, args.mode, args.workers, args.endpoints, token, epochs=args.epochs)
        print(json.dumps({"metrics": {k:v for k,v in metrics.items() if k != "centroids"}, "model": meta["version"]}, indent=2))
    elif args.cmd in ("status", "submit-job"):
        from .protocol import call, request, load_token
        message = request("JOB_STATUS") if args.cmd == "status" else request("TRAIN_JOB", mode=args.mode, workers=args.workers)
        print(json.dumps(call(args.coordinator, message, load_token(args.token_file)), indent=2))
    elif args.cmd == "evaluate":
        from .model_store import load_model, load_active
        from .manifest import load_manifest, manifest_hash, read_sample
        from .pipeline import evaluate
        import numpy as np
        W, b, meta = load_model(args.version) if args.version else load_active()
        manifest = load_manifest(args.dataset)
        if meta["dataset_hash"] != manifest_hash(manifest):
            raise ValueError("el dataset no coincide con el usado para entrenar")
        samples = sorted((sample for sample in manifest["samples"] if sample["split"] != "train"), key=lambda sample: sample["id"])
        if not samples:
            raise ValueError("no hay muestras de evaluación separadas")
        X = np.stack([read_sample(args.dataset, sample, manifest["kind"]) for sample in samples])
        metrics = meta["metrics"]
        result = evaluate(W, b, X, samples, meta["labels"], np.asarray(metrics["centroids"]), metrics["rejection_threshold"])
        print(json.dumps({"dataset_kind": manifest["kind"], "evaluation": result}, indent=2))
    elif args.cmd == "verify-model":
        from .model_store import load_active
        W,b,meta = load_active()
        print(json.dumps({"version": meta["version"], "shape": list(W.shape), "sha256": meta["sha256"]}))
    elif args.cmd == "init-synth":
        from .dataset import make_synthetic_dataset, count_images
        d = make_synthetic_dataset()
        print(json.dumps({"dataset": d, "images": count_images()}, indent=2))
    elif args.cmd == "list-participants":
        print(json.dumps(list_participants(), indent=2, ensure_ascii=False))
    elif args.cmd == "register":
        print(json.dumps(register_participant(args.name), indent=2, ensure_ascii=False))
    elif args.cmd == "rename":
        print(json.dumps(rename_participant(args.pid, args.name), indent=2, ensure_ascii=False))
    elif args.cmd == "authorize":
        print(json.dumps(authorize_participant(args.pid, not args.revoke), indent=2))
    elif args.cmd == "list-models":
        print(json.dumps(list_versions(), indent=2))
    elif args.cmd == "count":
        from .dataset import count_images
        print(json.dumps({"images": count_images(), "authorized_images": count_images(authorized_only=True)}, indent=2))
    elif args.cmd == "train-sequential":
        from .train_sequential import train_sequential
        metrics, meta = train_sequential(epochs=args.epochs, lr=args.lr)
        print(json.dumps({"metrics": metrics, "meta": meta}, indent=2))
    elif args.cmd == "train-parallel":
        from .train_parallel import train_parallel
        metrics, meta = train_parallel(workers=args.workers, epochs=args.epochs, lr=args.lr)
        print(json.dumps({"metrics": metrics, "meta": meta}, indent=2))
    elif args.cmd == "reload":
        W, b, meta = load_model(args.version)
        print(json.dumps({"loaded": args.version, "W_shape": list(W.shape),
                          "metrics": meta["metrics"], "labels": meta["labels"]}, indent=2))

if __name__ == "__main__":
    main()