import argparse
import json
from pathlib import Path

from .local import decide, release, run, validate_batch


def main():
    parser = argparse.ArgumentParser(description="Stage, review and release agent-ready orders")
    commands = parser.add_subparsers(dest="command", required=True)
    build = commands.add_parser("run")
    build.add_argument("source", type=Path)
    build.add_argument("--root", type=Path, default=Path("artifacts"))
    build.add_argument("--bedrock-model", help="Opt in to AWS Bedrock; default explanation is offline")
    build.add_argument("--region", default="us-east-1")
    for verb in ("review", "approve", "reject", "release"):
        p = commands.add_parser(verb)
        p.add_argument("batch", type=Path)
        if verb in {"approve", "reject"}:
            p.add_argument("--reviewer", required=True)
        if verb == "release":
            p.add_argument("--root", type=Path, default=Path("artifacts"))
    args = parser.parse_args()
    if args.command == "run":
        client = None
        if args.bedrock_model:
            import boto3
            client = boto3.client("bedrock-runtime", region_name=args.region)
        print(run(args.source, args.root, client, args.bedrock_model))
    elif args.command == "review":
        print(json.dumps(validate_batch(args.batch), indent=2))
        print((args.batch / "review.txt").read_text())
    elif args.command in {"approve", "reject"}:
        print(json.dumps(decide(args.batch, args.command, args.reviewer), indent=2))
    else:
        print(release(args.batch, args.root))


if __name__ == "__main__":
    main()
