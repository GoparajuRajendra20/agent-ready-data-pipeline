"""CLI entry point for converting, deploying and running the Serverless profiler.

Install the repository with `pip install -e .` before running this script.
Conversion and AWS lifecycle functions live in agent_ready.serverless.
"""
import argparse
import json
from pathlib import Path

import boto3
from agent_ready.serverless import convert_profiler, deploy_profiler, wait_for_run


def main():
    """Coordinate the stages and save AWS responses as execution evidence."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--name", default="ai-data-profiler-notebook")
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--converter-python", type=Path)
    parser.add_argument("--output", type=Path, default=Path("artifacts/serverless"))
    args = parser.parse_args()
    session = boto3.Session(region_name=args.region)
    account = session.client("sts").get_caller_identity()["Account"]
    definition = convert_profiler(args.output, f"workshop-curated-data-{account}",
                                  args.converter_python)
    arn = deploy_profiler(session, definition, account, args.name)
    client = session.client("mwaa-serverless")
    started = client.start_workflow_run(WorkflowArn=arn)
    evidence = {"workflow_arn": arn, "run_id": started["RunId"], "status": started["Status"]}
    (args.output / "run.json").write_text(json.dumps(evidence, indent=2))
    print(json.dumps(evidence, indent=2))

    def save_result(result):
        # Persist intermediate states as well, so a timeout retains a run to inspect.
        (args.output / "result.json").write_text(json.dumps(result, indent=2, default=str))
        print(result["RunDetail"]["RunState"], flush=True)

    wait_for_run(client, arn, started["RunId"], on_result=save_result)


if __name__ == "__main__":
    main()
