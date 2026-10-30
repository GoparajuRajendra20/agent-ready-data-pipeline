# Agent-Ready Data Pipeline

**Validate data before an AI agent can act on it.**

An AWS Boston workshop project using Glue Data Quality, Athena, Amazon Bedrock,
Amazon MWAA and SageMaker Unified Studio. Includes the recovered workshop source,
a completed MWAA Serverless data profiler, and a locally runnable extension with
explicit quarantine and approval controls.

```mermaid
flowchart LR
    S3[CSV arrives in S3] --> E[EventBridge + Lambda]
    E --> M[MWAA DAG]
    M --> G[Glue ETL + DQDL]
    G --> Q[Quarantine + excluded rows]
    G --> C[Candidate Parquet]
    C --> A[Athena validation]
    A --> B[Bedrock explanation]
    B --> H{Human approval}
    H -->|Approve| R[Released catalog + Parquet]
    H -->|Reject| X[No release]
    R --> P[Agent / analytics consumer]
```

The diagram describes the **portfolio extension**. The original workshop runs Glue
separately, publishes curated data before approval, and triggers its DAG manually.
The local extension enforces the release gate; its corresponding AWS deployment
code is included and has not been run end to end in AWS. See [verification](docs/verification.md).

## Verified sample results

| Input | Qualified completed orders | Quarantined | Excluded by status | Revenue |
|---:|---:|---:|---:|---:|
| 12 | 7 | 2 | 3 | $799.74 |

Six DQDL rules identify four passes and two failures: nonpositive prices and
quantities. The rejected records are orders `1011` and `1012`. Pending/cancelled
orders are accounted for separately. The local implementation also handles nulls,
malformed numbers, duplicate IDs, schema drift and invalid dates.

## Live AWS walkthrough — stages 1–5

Executed in the workshop account on **October 30, 2026 (America/New_York)**. These are actual UI screenshots and execution results. The domain, IAM role, Glue job, crawler, and provisioned MWAA environment already existed; they were inspected and reused. The setup wizard was not replayed to create a duplicate domain.

### 1. SageMaker Unified Studio and resource discovery

Opened the existing Studio domain and confirmed its administration role is `AmazonSageMakerAdminIAMExecutionRole`. The project provides the Data explorer, data processing jobs, notebooks, Query Editor, and Workflows used throughout this walkthrough.

![Existing Studio domain and administration role](docs/screenshots/00-domain-existing-admin-role.png)
![Studio project ready](docs/screenshots/00-studio-project-ready.png)

Located `workshop-etl-transform` under Data processing jobs, inspected its script, and selected the connected provisioned MWAA environment. Studio reported the environment running and exposed its DAG. The existing connection was retained.

![Glue job discovered in Studio](docs/screenshots/01-studio-glue-job-discovered.png)
![Inspecting the Glue transformation script](docs/screenshots/02-glue-script-and-dqdl.png)
![Selecting the connected MWAA environment](docs/screenshots/01-mwaa-environment-selector.png)
![Connected MWAA environment running](docs/screenshots/01-mwaa-connected-running.png)

Browsed the raw S3 object and previewed the original 12-record CSV, including the negative quantity and price in orders 1011 and 1012.

![Raw vendor CSV preview](docs/screenshots/01-raw-sample-orders-csv.png)

### 2. Run Glue, inspect data quality, quarantine, and catalog

Clicked **Run** on `workshop-etl-transform`. The new run started at approximately 04:31 and finished successfully at 04:33, with a reported duration of **1 minute 34 seconds**. Run ID: `jr_0d9882a6faa124e86a25a72211282e8527107cbb5c9a5fde0d8d7ad3a3ff4a2b`.

![Glue run submitted](docs/screenshots/03-glue-run-started.png)
![Glue run succeeded](docs/screenshots/04-glue-run-succeeded.png)

Opened the **Data quality** tab and inspected the actual DQDL evaluation. Four rules passed; price and quantity checks failed as intended. A failed quality evaluation here identifies bad input while the ETL job itself succeeds and quarantines it.

| DQDL rule | Observed result |
|---|---|
| `RowCount > 0` | Passed; 12 rows |
| `Completeness "order_id" = 1.0` | Passed |
| `Completeness "customer_id" > 0.95` | Passed; 1.0 |
| `ColumnValues "price" > 0` | Failed; negative price −10 |
| `ColumnValues "quantity" > 0` | Failed; negative quantity −2 |
| `ColumnCount = 7` | Passed; 7 columns |

![All six AWS Glue quality rule outcomes](docs/screenshots/05-glue-data-quality-rule-details.png)

Used Studio **Data** to inspect both output prefixes. The fresh curated `orders/` Parquet object and quarantine `bad-records/` Parquet object were both timestamped around 04:33. Seven completed valid orders are curated; two invalid orders are quarantined; three pending/cancelled orders are excluded by status.

![Curated orders Parquet in the Data explorer](docs/screenshots/06-curated-parquet-output.png)
![Quarantined Parquet in the Data explorer](docs/screenshots/07-quarantined-parquet-output.png)

Started `workshop-curated-crawler` from the Studio notebook, then polled until it returned **READY**. Listing `workshop_db` tables returned **orders**. This registers the curated Parquet for SQL consumers.

![Crawler started from the notebook](docs/screenshots/08-crawler-started-notebook.png)
![Crawler READY and orders registered](docs/screenshots/09-crawler-ready-orders-catalog.png)

### 3. Bedrock explanation and human approval in MWAA

Ran the workshop DAG-upload Python cell **inside the Studio notebook**, writing `dags/agentic_data_pipeline.py` to the existing MWAA DAG bucket. Opened Airflow and triggered a fresh manual run, `manual__2026-10-30T08:36:00.266283+00:00`.

![Notebook confirms DAG upload](docs/screenshots/11-notebook-dag-upload-confirmation.png)
![Airflow manual trigger](docs/screenshots/12-airflow-trigger-dialog.png)

Observed `verify_data_exists`, `athena_quality_check`, and `bedrock_summarize_dq` succeed. The fourth task, `human_approval`, paused in **DEFERRED** state. This demonstrates that the approval gate actually waited for a decision.

![Three successful tasks and deferred human approval](docs/screenshots/13-airflow-three-success-one-deferred.png)

Inspected the Bedrock task log, which summarizes the 12 input records, seven curated orders, and two quarantined records. The workshop prompt embeds these sample counts; this baseline is not a dynamic root-cause verification system. AI text saying a run is approved does not grant approval—the Airflow decision controls task completion.

![Actual Bedrock summary in task logs](docs/screenshots/14-bedrock-summary-task-log.png)

Opened Required Actions, submitted **Approve**, and confirmed the DAG finished successfully. The approval task log records **“Approved. Proceeding with downstream tasks…”** at approximately 04:39:37.

![Approval submitted through Airflow](docs/screenshots/14-airflow-approval-submitted.png)
![All four tasks completed](docs/screenshots/15-airflow-approved-success.png)
![Human approval resumed the task](docs/screenshots/15-human-approval-resumed-log.png)

Ran the separate Bedrock self-healing analysis cell. It produced a root-cause hypothesis, PySpark repair proposal, vendor email draft, and recommendation. **The generated code was not executed and the email was not sent.** Its proposal set a negative quantity to zero and invented a price of 0.01; zero still violates `quantity > 0`, and fabricated prices lack business justification. The original bad records remain quarantined. This is concrete evidence for retaining human review.

![Bedrock repair code and vendor notification draft](docs/screenshots/16-bedrock-self-healing-analysis.png)

### 4. MWAA Serverless — both deployment approaches

**Approach A: Studio visual editor.** Selected MWAA Serverless, created `ai-data-profiler`, added an AthenaOperator task named `profile-orders-data`, entered the profiling SQL for `workshop_db.orders`, and configured **Manual only** with the existing `workshop-mwaa-execution-role`.

![Selecting AthenaOperator](docs/screenshots/17-visual-profiler-select-athena.png)
![Athena profiling query and database](docs/screenshots/18-visual-athena-query-configuration.png)
![Workflow name, manual trigger, and execution role](docs/screenshots/19-visual-workflow-name-role-manual-trigger.png)
![Saved visual profiler canvas](docs/screenshots/20-visual-profiler-saved-canvas.png)

Saved and ran the visual workflow. The run drawer confirms success. Three manual test runs were submitted while the UI initially retained a queued view; all three completed successfully. The first run, `TmMOusQ1Obgf2CN`, reported **1 minute 9 seconds**; the subsequent runs reported 51 and 46 seconds.

![Visual workflow run submission](docs/screenshots/20-visual-profiler-run-submitted.png)
![Visual Serverless profiler successful runs](docs/screenshots/23-visual-profiler-success.png)

**Approach B: notebook conversion and API deployment.** Built a separate virtual environment in the Studio notebook, installed the converter, and converted the Python Athena DAG into Serverless YAML. Uploaded the generated YAML to S3 and updated the already-created `ai-data-profiler-notebook` workflow, then started a fresh run. Updating reused the earlier workflow rather than creating a conflicting duplicate name.

The executable notebook cells are preserved in [conversion script](scripts/notebook_profiler_convert.py) and [deployment script](scripts/notebook_profiler_deploy.py). The deployment cell polls the actual run state instead of treating STARTING as success.

![Notebook Python-to-YAML conversion succeeded](docs/screenshots/21-notebook-converted-to-yaml.png)
![Notebook upload, deployment, and successful run](docs/screenshots/22-notebook-deployed-run-success.png)

Run `rYdQ4V7LJTRWY9k` reached **SUCCESS**, with a reported duration of **49 seconds**, starting at 08:43:09 UTC and completing at 08:43:59 UTC. This validates the API-triggered profiling approach as well as the visual approach.

### 5. End-to-end verification in Studio Query Editor

Created the querybook **Workshop end-to-end verification** and executed all three SQL checks against `workshop_db.orders`.

**Record count and revenue:** `COUNT(*) = 7`, `ROUND(SUM(total_amount), 2) = 799.74`.

![Athena count and revenue result](docs/screenshots/25-query-record-count-and-revenue.png)

**Quality of curated data:** seven total rows, **zero nonpositive amounts**, and **zero null customer IDs**.

![Athena zero-issue quality result](docs/screenshots/26-query-zero-quality-issues.png)

**Agent-facing profile:** seven orders across four customers, minimum 49.99, maximum 199.98, average 114.25, with dates January 15–19, 2024.

![Complete Athena data profile](docs/screenshots/27-query-complete-data-profile.png)

| Profile field | Actual value |
|---|---:|
| total_records | 7 |
| unique_customers | 4 |
| min_order | 49.99 |
| max_order | 199.98 |
| avg_order | 114.25 |
| earliest_order | 2024-01-15 |
| latest_order | 2024-01-19 |

The [executed notebook export](notebooks/workshop-executed.ipynb) preserves the notebook code and outputs, with the AWS account ID replaced in the exported file. Screenshots retain the original UI context and account identifiers; they contain synthetic workshop data. The repository remains private.

## Run locally

Python 3.11+; no AWS account required for this demo.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e '.[dev]'

BATCH=$(agent-ready run data/sample_orders.csv)
agent-ready review "$BATCH"
# After reviewing the measured report and explanation:
agent-ready approve "$BATCH" --reviewer "Your Name"
agent-ready release "$BATCH"

pytest -q
```

Before approval, only `artifacts/batches/<batch-id>/` exists. After approval,
`artifacts/released/<batch-id>/orders.parquet` becomes available to consumers.
Use `agent-ready reject "$BATCH" --reviewer "Your Name"` to exercise rejection
on a fresh batch/root. A decision is final for that local batch; a second decision
fails. The local reviewer name is an audit label, not an authentication mechanism.

Each batch contains Parquet, quarantine reasons, excluded rows, six rule results,
a profile, an explanation and SHA-256 checksums. Replaying identical input and
policy reuses the batch. Changed artifacts fail verification before release.

The default explanation is deterministic and offline. To use real Bedrock with
your normal AWS credential chain:

```bash
agent-ready run data/sample_orders.csv --root artifacts/bedrock \
  --bedrock-model us.amazon.nova-lite-v1:0 --region us-east-1
```

Bedrock receives aggregate facts rather than raw customer records. AI text is
advisory; it never repairs prices, executes generated code or approves a release.

## Repository

| Path | Purpose |
|---|---|
| `reference/workshop/` | Source recovered from the existing AWS account; account ID redacted |
| `data/sample_orders.csv` | Original synthetic workshop fixture |
| `src/agent_ready/` | Local ETL, checksummed review/release and S3 event handler |
| `glue/transform.py` | AWS extension: per-object snapshot, DQDL and candidate output |
| `dags/agent_ready_orders.py` | AWS extension: Glue → measured Athena/Bedrock → approval → release |
| `infra/template.json` | SAM/CloudFormation extension for an existing MWAA environment |
| `scripts/deploy_profiler.py` | Convert, deploy and run the workshop Serverless profiler |
| `serverless/` | Actual converted profiler definition and Python source, account ID redacted |
| `sql/` | Verification and data profiling queries |
| `docs/evidence/` | Sanitized evidence of actual AWS and local results |
| `tests/` | Data contract, release governance and event replay tests |

## What was completed

All five workshop stages were verified in the live environment. Glue was rerun, all six DQ outcomes inspected, outputs browsed, the crawler run, the notebook DAG deployed, Airflow approval completed, Bedrock analysis generated, both Serverless approaches run successfully, and all three final SQL checks executed. Existing Studio infrastructure was reused. The extension adds measured summaries, exact decimal money, explicit release controls, tests, CI and infrastructure as code.

See [AWS reproduction](docs/aws.md), [verification and limits](docs/verification.md),
[project provenance](docs/provenance.md), and [resume/interview notes](docs/resume.md).

## GitHub repository

Repository: [GoparajuRajendra20/agent-ready-data-pipeline](https://github.com/GoparajuRajendra20/agent-ready-data-pipeline)

The local `main` branch tracks `origin/main`. To publish future changes:

```bash
git add .
git commit -m "Describe your changes"
git push
```

Configure your Git author name and email if they are not already set.
Generated data, environments and credentials are ignored.
The workshop source is attributed in [NOTICE](NOTICE).
