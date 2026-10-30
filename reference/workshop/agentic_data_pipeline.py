"""Recovered four-task workshop DAG; explanatory comments added after extraction.

Account ID is redacted. This snapshot uses the workshop's fixed-count prompt;
it is retained separately from the measured, release-gated extension.
"""

# Retain the original workshop DAG interface so the recovered executable code stays unchanged.
from airflow import DAG

# Use Athena against the cataloged Parquet so verification matches downstream SQL consumers.
from airflow.providers.amazon.aws.operators.athena import AthenaOperator

# Require an actual Airflow human response; an AI-generated approval phrase is not a decision.
from airflow.providers.standard.operators.hitl import ApprovalOperator

# Keep custom validation and evidence handling in Python tasks where failures stop the dependency chain.
from airflow.providers.standard.operators.python import PythonOperator

# Keep scheduling dates and approval timeouts explicit so execution does not depend on wall-clock defaults.
from datetime import datetime

# Use the MWAA execution role through the AWS credential chain; credentials stay outside source code.
import boto3

# Exchange measured evidence as structured data rather than reconstructing facts from prose logs.
import json

# Keep the exported account redacted; deploying this reference requires the real workshop account configuration.
ACCOUNT_ID = "000000000000"

# Use the workshop naming convention so verification and SQL output refer to the same curated bucket.
CURATED_BUCKET = f"workshop-curated-data-{ACCOUNT_ID}"

# Keep the workshop’s presence check separate from SQL verification so missing output fails first.
def verify_data_exists(**context):
    # Baseline checks object presence, not Parquet contents or complete pagination.

    # Use task-time clients so importing the DAG does not initiate AWS work.
    s3 = boto3.client("s3")

    # Look only at the curated orders prefix; query-result objects must not satisfy the data-presence check.
    resp = s3.list_objects_v2(Bucket=CURATED_BUCKET, Prefix="orders/")

    # Retain the workshop’s object-count check; this counts returned objects, not rows or verified Parquet files.
    count = len(resp.get("Contents", []))

    # Stop early when the curated prefix is empty instead of running SQL on absent output.
    if count == 0:

        # Make absent curated data a workflow failure rather than an empty approval request.
        raise ValueError("No data in curated bucket!")

    # Leave the workshop diagnostic intact; file-format verification would require additional logic.
    print(f"Found {count} parquet files")

# Separate the explanation task from the human decision so AI text cannot complete approval itself.
def bedrock_summarize_dq(**context):
    """Use Amazon Bedrock to generate a plain-English summary for the reviewer."""

    # Use the workshop’s explicit Bedrock region for the configured cross-region inference profile.
    bedrock = boto3.client("bedrock-runtime", region_name="us-east-1")
    # Counts are supplied by the sample prompt, not independently inferred by AI.

    # Preserve the original fixed-count prompt for provenance; it is an explanation demo, not independent metric validation.
    prompt = "Summarize this data pipeline run for a human reviewer: ETL processed 12 CSV records. 7 valid completed orders written to curated bucket as Parquet. 2 invalid records with negative price/quantity were quarantined. Athena validated 7 records with 0 quality issues. Provide a concise 2-sentence approval summary."

    # Call Bedrock for reviewer prose after the upstream checks, without giving it data-mutation authority.
    response = bedrock.converse(

        # Retain the workshop Nova Lite inference profile so annotation does not change the deployed model choice.
        modelId="us.amazon.nova-lite-v1:0",

        # Send the preserved sample facts as the prompt; changing those facts would change this reference behavior.
        messages=[{"role": "user", "content": [{"text": prompt}]}]

    # Close this task or model call without altering the arguments preserved from the original implementation.
    )

    # Retain the workshop’s first-text-block extraction rather than changing response handling during annotation.
    summary = response["output"]["message"]["content"][0]["text"]

    # Keep the model explanation visible in task logs for review and workshop evidence.
    print(f"Bedrock AI Summary: {summary}")

    # Store the explanation for downstream inspection without treating it as an approval response.
    context["ti"].xcom_push(key="ai_summary", value=summary)

# Declare the workshop’s manual workflow independently of the separate release-gated extension.
with DAG(

    # Preserve the existing DAG identifier so annotation does not create a different workflow in Airflow.
    dag_id="agentic_data_pipeline",

    # Require an explicit trigger for this sample rather than processing the same data on a timer.
    schedule=None,

    # Retain the original eligibility date; disabling catchup below prevents historical backfill.
    start_date=datetime(2024, 1, 1),

    # Avoid replaying historical scheduling intervals when this workshop DAG is first loaded.
    catchup=False,

    # Keep the DAG discoverable by its workshop services and human-review purpose.
    tags=["workshop", "agentic", "hitl", "bedrock"],

# Keep these task definitions under the same DAG context so dependencies belong to one run.
) as dag:

    # Create a dedicated first task so missing curated output blocks the rest of the workshop workflow.
    t_check = PythonOperator(

        # Keep task identity stable because Airflow logs, dependencies, and XCom references depend on it.
        task_id="verify_data_exists",

        # Use the existing presence-check callable without embedding AWS work in DAG parsing.
        python_callable=verify_data_exists,

    # Close this task or model call without altering the arguments preserved from the original implementation.
    )

    # This task executes SQL; this baseline does not reject a nonzero invalid count.

    # Keep SQL verification explicit in the graph; successful execution alone does not enforce a zero-invalid result here.
    t_athena = AthenaOperator(

        # Keep task identity stable because Airflow logs, dependencies, and XCom references depend on it.
        task_id="athena_quality_check",

        # Measure curated count and nonpositive amounts while preserving the baseline SQL exactly.
        query="SELECT COUNT(*) as total, COUNT(CASE WHEN total_amount <= 0 THEN 1 END) as invalid FROM workshop_db.orders",

        # Use the crawler-registered workshop database so SQL queries the curated orders table.
        database="workshop_db",

        # Store Athena result files outside orders/ so they do not contaminate the curated data prefix.
        output_location=f"s3://{CURATED_BUCKET}/athena-results/",

    # Close this task or model call without altering the arguments preserved from the original implementation.
    )

    # Separate model invocation from SQL so failures and AI explanation logs remain independently visible.
    t_llm = PythonOperator(

        # Keep task identity stable because Airflow logs, dependencies, and XCom references depend on it.
        task_id="bedrock_summarize_dq",

        # Invoke the preserved summary callable at task runtime rather than during scheduler imports.
        python_callable=bedrock_summarize_dq,

    # Close this task or model call without altering the arguments preserved from the original implementation.
    )

    # The workshop puts review after explanation to demonstrate a human decision.
    # It does not prevent consumers reading already-written curated data; the
    # separate extension delays publication when approval must govern data access.

    # Pause after explanation for a real decision; this baseline has already written curated data before approval.
    t_approval = ApprovalOperator(

        # Keep task identity stable because Airflow logs, dependencies, and XCom references depend on it.
        task_id="human_approval",

        # Give the reviewer a recognizable decision request; its wording does not itself grant approval.
        subject="Pipeline validated - AI summary generated. Review and approve to finalize.",

    # Close this task or model call without altering the arguments preserved from the original implementation.
    )

    # Require file verification, SQL execution, and explanation before exposing the human decision task.
    t_check >> t_athena >> t_llm >> t_approval
