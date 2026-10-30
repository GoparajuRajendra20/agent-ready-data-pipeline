"""Recovered four-task workshop DAG; explanatory comments added after extraction.

Account ID is redacted. This snapshot uses the workshop's fixed-count prompt;
it is retained separately from the measured, release-gated extension.
"""
from airflow import DAG
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from airflow.providers.standard.operators.hitl import ApprovalOperator
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime
import boto3
import json

ACCOUNT_ID = "000000000000"
CURATED_BUCKET = f"workshop-curated-data-{ACCOUNT_ID}"

def verify_data_exists(**context):
    # Baseline checks object presence, not Parquet contents or complete pagination.
    s3 = boto3.client("s3")
    resp = s3.list_objects_v2(Bucket=CURATED_BUCKET, Prefix="orders/")
    count = len(resp.get("Contents", []))
    if count == 0:
        raise ValueError("No data in curated bucket!")
    print(f"Found {count} parquet files")

def bedrock_summarize_dq(**context):
    """Use Amazon Bedrock to generate a plain-English summary for the reviewer."""
    bedrock = boto3.client("bedrock-runtime", region_name="us-east-1")
    # Counts are supplied by the sample prompt, not independently inferred by AI.
    prompt = "Summarize this data pipeline run for a human reviewer: ETL processed 12 CSV records. 7 valid completed orders written to curated bucket as Parquet. 2 invalid records with negative price/quantity were quarantined. Athena validated 7 records with 0 quality issues. Provide a concise 2-sentence approval summary."
    response = bedrock.converse(
        modelId="us.amazon.nova-lite-v1:0",
        messages=[{"role": "user", "content": [{"text": prompt}]}]
    )
    summary = response["output"]["message"]["content"][0]["text"]
    print(f"Bedrock AI Summary: {summary}")
    context["ti"].xcom_push(key="ai_summary", value=summary)

with DAG(
    dag_id="agentic_data_pipeline",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["workshop", "agentic", "hitl", "bedrock"],
) as dag:

    t_check = PythonOperator(
        task_id="verify_data_exists",
        python_callable=verify_data_exists,
    )

    # This task executes SQL; this baseline does not reject a nonzero invalid count.
    t_athena = AthenaOperator(
        task_id="athena_quality_check",
        query="SELECT COUNT(*) as total, COUNT(CASE WHEN total_amount <= 0 THEN 1 END) as invalid FROM workshop_db.orders",
        database="workshop_db",
        output_location=f"s3://{CURATED_BUCKET}/athena-results/",
    )

    t_llm = PythonOperator(
        task_id="bedrock_summarize_dq",
        python_callable=bedrock_summarize_dq,
    )

    # The workshop puts review after explanation to demonstrate a human decision.
    # It does not prevent consumers reading already-written curated data; the
    # separate extension delays publication when approval must govern data access.
    t_approval = ApprovalOperator(
        task_id="human_approval",
        subject="Pipeline validated - AI summary generated. Review and approve to finalize.",
    )

    t_check >> t_athena >> t_llm >> t_approval
