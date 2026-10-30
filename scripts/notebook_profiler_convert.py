"""Conversion notebook cell: run after installing this repository in the kernel.

The executed workshop notebook preserves the original standalone cells and output.
This maintained cell delegates conversion to the shared implementation.
"""
from pathlib import Path
import tempfile

import boto3
from agent_ready.serverless import convert_profiler


def convert_in_notebook(session, output):
    """Resolve the current account and return the converted YAML's path."""
    account = session.client("sts").get_caller_identity()["Account"]
    definition = convert_profiler(output, f"workshop-curated-data-{account}")
    print("Converted to YAML:", definition)
    print(definition.read_text()[:1200])
    return account, definition


if __name__ == "__main__":
    # These two values are the explicit inputs to the deployment cell.
    account_id, definition_path = convert_in_notebook(
        boto3.Session(region_name="us-east-1"),
        Path(tempfile.mkdtemp(prefix="profiler-evidence-")),
    )
