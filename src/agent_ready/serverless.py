"""Convert and deploy the workshop profiler without importing Airflow locally.

AWS clients are supplied by callers so conversion, deployment and monitoring
can be used separately from either a notebook or the command line.
"""
import os
from pathlib import Path
import subprocess
import tempfile
import time
import venv

# Profile the curated table rather than the raw vendor export: agents need to
# reason about the same qualified records that analytics consumers will query.
# Aggregates keep the response small; they are not a substitute for row validation.
PROFILE_QUERY = """SELECT COUNT(*) AS total_records,
COUNT(DISTINCT customer_id) AS unique_customers,
ROUND(MIN(total_amount),2) AS min_order, ROUND(MAX(total_amount),2) AS max_order,
ROUND(AVG(total_amount),2) AS avg_order, MIN(order_date) AS earliest_order,
MAX(order_date) AS latest_order FROM workshop_db.orders"""
ACTIVE_STATES = {"STARTING", "QUEUED", "RUNNING"}


def write_profiler_dag(output, curated_bucket):
    """Generate the single-task DAG used as input to the official converter."""
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    source = output / "profiler_dag.py"
    source.write_text(f'''"""On-demand aggregate profile of validated workshop orders."""
from airflow import DAG
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from datetime import datetime

with DAG(dag_id="ai_data_profiler", schedule=None,
         start_date=datetime(2024, 1, 1), catchup=False,
         tags=["serverless", "profiling"]) as dag:
    profile = AthenaOperator(
        task_id="profile_orders_data",
        query={PROFILE_QUERY!r},
        database="workshop_db",
        output_location="s3://{curated_bucket}/profiling-results/",
    )
''')
    return source


def convert_profiler(output, curated_bucket, converter_python=None):
    """Return a YAML definition, isolating converter dependencies from the host."""
    output = Path(output).resolve()
    source = write_profiler_dag(output, curated_bucket)
    # Converter/Airflow dependencies can conflict with the managed notebook kernel.
    # Spend extra setup time on an isolated interpreter rather than upgrading the
    # running kernel; strip inherited Python paths so isolation is not bypassed.
    env = {k: v for k, v in os.environ.items() if k not in {"PYTHONPATH", "PYTHONHOME"}}
    if converter_python is None:
        with tempfile.TemporaryDirectory(prefix="dagconv-") as directory:
            venv.create(directory, with_pip=True, system_site_packages=False)
            python = Path(directory) / "bin/python"
            isolated = {**env, "VIRTUAL_ENV": directory,
                        "PATH": str(python.parent) + os.pathsep + env.get("PATH", "")}
            subprocess.run([str(python), "-m", "pip", "install", "fastapi<0.121",
                            "python-to-yaml-dag-converter-mwaa-serverless"],
                           check=True, env=isolated)
            _convert(python, source, output, isolated)
    else:
        _convert(Path(converter_python), source, output, env)
    return output / "ai_data_profiler.yaml"


def _convert(python, source, output, env):
    """Keep subprocess execution identical for existing and temporary interpreters."""
    subprocess.run([str(python), "-m", "dag_converter.cli", "convert", str(source),
                    "--output", str(output)], env=env, check=True)


def find_workflow(client, name):
    """Search every page; a matching workflow may not be in the first response."""
    token = None
    while True:
        page = client.list_workflows(**({"NextToken": token} if token else {}))
        match = next((w for w in page.get("Workflows", []) if w["Name"] == name), None)
        if match:
            return match
        token = page.get("NextToken")
        if not token:
            return None


def deploy_profiler(session, definition, account, name, *, update_existing=False):
    """Upload YAML and create a workflow; updating existing work requires opt-in."""
    client = session.client("mwaa-serverless")
    existing = find_workflow(client, name)
    # A familiar workflow name may belong to an earlier deployment. Refuse updates
    # by default so an ordinary rerun cannot replace work that was not reviewed.
    # The notebook opts in explicitly when refreshing its own workshop definition.
    if existing and not update_existing:
        raise RuntimeError(f"Workflow {name} already exists; inspect it or choose another --name")
    bucket, key = f"workshop-raw-data-{account}", "workflows/ai_data_profiler.yaml"
    session.client("s3").upload_file(str(definition), bucket, key)
    options = {"DefinitionS3Location": {"Bucket": bucket, "ObjectKey": key},
               "RoleArn": f"arn:aws:iam::{account}:role/workshop-mwaa-execution-role"}
    if existing:
        client.update_workflow(WorkflowArn=existing["WorkflowArn"], **options)
        return existing["WorkflowArn"]
    return client.create_workflow(Name=name, **options)["WorkflowArn"]


def wait_for_run(client, arn, run_id, *, timeout=900, interval=10, on_result=None):
    """Monitor an existing run; never submit another run when monitoring times out."""
    # A local timeout says monitoring stopped, not that AWS stopped executing.
    # Keep watching the same run ID and never resubmit automatically: doing so
    # could duplicate queries and cost while the original run is still queued.
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = client.get_workflow_run(WorkflowArn=arn, RunId=run_id)
        if on_result:
            on_result(result)
        state = result["RunDetail"]["RunState"]
        if state not in ACTIVE_STATES:
            if state != "SUCCESS":
                raise RuntimeError(f"Workflow did not succeed: {state}")
            return result
        time.sleep(interval)
    raise TimeoutError("Workflow still active; inspect the existing run before retrying")
