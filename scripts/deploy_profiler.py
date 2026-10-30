"""Convert a Python DAG, upload its YAML and run MWAA Serverless in an existing workshop account.

Run in CloudShell with workshop credentials. Requires the workshop execution role.
No new IAM permissions or infrastructure are created.
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time
import venv

import boto3

QUERY = """SELECT COUNT(*) AS total_records, COUNT(DISTINCT customer_id) AS unique_customers,
ROUND(MIN(total_amount),2) AS min_order, ROUND(MAX(total_amount),2) AS max_order,
ROUND(AVG(total_amount),2) AS avg_order, MIN(order_date) AS earliest_order,
MAX(order_date) AS latest_order FROM workshop_db.orders"""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--name", default="ai-data-profiler-notebook")
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--converter-python", type=Path)
    parser.add_argument("--output", type=Path, default=Path("artifacts/serverless"))
    args = parser.parse_args()
    session = boto3.Session(region_name=args.region)
    account = session.client("sts").get_caller_identity()["Account"]
    raw = f"workshop-raw-data-{account}"
    curated = f"workshop-curated-data-{account}"
    args.output.mkdir(parents=True, exist_ok=True)
    source = args.output / "profiler_dag.py"
    source.write_text(f'''from airflow import DAG
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from datetime import datetime
with DAG(dag_id="ai_data_profiler", schedule=None, start_date=datetime(2024,1,1), catchup=False, tags=["serverless","profiling"]) as dag:
    profile = AthenaOperator(task_id="profile_orders_data", query={QUERY!r}, database="workshop_db", output_location="s3://{curated}/profiling-results/")
''')
    converter = args.converter_python
    if converter is None:
        envdir = Path(tempfile.mkdtemp(prefix="dagconv-"))
        venv.create(envdir, with_pip=True)
        converter = envdir / "bin/python"
        subprocess.run([str(converter), "-m", "pip", "install", "fastapi<0.121",
                        "python-to-yaml-dag-converter-mwaa-serverless"], check=True)
    env = {k: v for k, v in os.environ.items() if k not in {"PYTHONPATH", "PYTHONHOME"}}
    subprocess.run([str(converter), "-m", "dag_converter.cli", "convert", str(source.resolve()),
                    "--output", str(args.output.resolve())], env=env, check=True)
    definition = args.output / "ai_data_profiler.yaml"
    s3 = session.client("s3")
    key = "workflows/ai_data_profiler.yaml"
    client = session.client("mwaa-serverless")
    existing = []
    token = None
    while True:
        page = client.list_workflows(**({"NextToken": token} if token else {}))
        existing.extend(page.get("Workflows", []))
        token = page.get("NextToken")
        if not token:
            break
    match = next((w for w in existing if w["Name"] == args.name), None)
    if match:
        # Do not silently update an existing definition; preserve remote work.
        raise RuntimeError(f"Workflow {args.name} already exists; inspect it or choose another --name")
    s3.upload_file(str(definition), raw, key)
    created = client.create_workflow(Name=args.name, DefinitionS3Location={"Bucket": raw, "ObjectKey": key},
                                     RoleArn=f"arn:aws:iam::{account}:role/workshop-mwaa-execution-role")
    arn = created["WorkflowArn"]
    started = client.start_workflow_run(WorkflowArn=arn)
    evidence = {"workflow_arn": arn, "run_id": started["RunId"], "status": started["Status"]}
    (args.output / "run.json").write_text(json.dumps(evidence, indent=2))
    print(json.dumps(evidence, indent=2))
    deadline = time.monotonic() + 900
    while time.monotonic() < deadline:
        result = client.get_workflow_run(WorkflowArn=arn, RunId=started["RunId"])
        (args.output / "result.json").write_text(json.dumps(result, indent=2, default=str))
        status = result["RunDetail"]["RunState"]
        print(status, flush=True)
        if status not in {"STARTING", "RUNNING", "QUEUED"}:
            if status != "SUCCESS":
                raise RuntimeError(f"Workflow did not succeed: {status}; inspect result.json")
            return
        time.sleep(10)
    raise TimeoutError("Workflow still active after 15 minutes; inspect it before retrying")


if __name__ == "__main__":
    main()
