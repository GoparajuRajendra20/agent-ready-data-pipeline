"""S3 EventBridge event -> idempotent MWAA DAG run; no credentials in code."""
import hashlib
import json
import os

import boto3
from botocore.exceptions import ClientError


def handler(event, context):
    """Translate a raw-object event into one repeatable Airflow DAG run identity."""
    detail = event["detail"]
    bucket, obj = detail["bucket"]["name"], detail["object"]
    key, etag = obj["key"], obj["etag"].strip('"')
    if bucket != os.environ["RAW_BUCKET"] or not key.startswith("incoming/") or not key.endswith(".csv"):
        return {"ignored": True}
    # Object identity, including its version, makes event replays reuse a run ID.
    identity = json.dumps([bucket, key, etag, obj.get("version-id")], separators=(",", ":"))
    batch = hashlib.sha256(identity.encode()).hexdigest()[:20]
    try:
        response = boto3.client("mwaa").invoke_rest_api(
            Name=os.environ["MWAA_ENVIRONMENT"], Path="/dags/agent_ready_orders/dagRuns", Method="POST",
            Body={"dag_run_id": f"s3__{batch}", "logical_date": None,
                  "conf": {"batch_id": batch, "source_key": key, "source_etag": etag}})
    except ClientError as exc:
        if exc.response.get("RestApiStatusCode") == 409:
            return {"batch_id": batch, "duplicate": True}
        raise
    status = response["RestApiStatusCode"]
    if status not in {200, 201, 409}:
        raise RuntimeError(f"MWAA rejected event: HTTP {status}")
    return {"batch_id": batch, "duplicate": status == 409}
