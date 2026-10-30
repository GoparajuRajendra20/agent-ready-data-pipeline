"""Deployment notebook cell: consumes account_id and definition_path from conversion."""
import json

import boto3
from agent_ready.serverless import deploy_profiler, wait_for_run


def deploy_in_notebook(session, definition, account, *, update_existing=False):
    """Deploy one definition and return its verified successful run response."""
    arn = deploy_profiler(session, definition, account, "ai-data-profiler-notebook",
                          update_existing=update_existing)
    client = session.client("mwaa-serverless")
    run = client.start_workflow_run(WorkflowArn=arn)
    print("Run started:", run["RunId"], run["Status"], flush=True)
    result = wait_for_run(client, arn, run["RunId"])
    print(json.dumps(result["RunDetail"], default=str, indent=2))
    return result


if __name__ == "__main__":
    # Explicit opt-in matches the workshop rerun that updated its own profiler.
    # This cell runs in the SAME notebook kernel as the conversion cell.
    result = deploy_in_notebook(boto3.Session(region_name="us-east-1"),
                                definition_path, account_id, update_existing=True)
