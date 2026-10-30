# Agent-Ready Data Pipeline

A data quality and orchestration project from the AWS Boston **AI Across the Stack** workshop, built with SageMaker Unified Studio, Glue, Athena, Bedrock, and MWAA.

- **Problem:** bad vendor data can become bad decisions when AI agents consume it without validation.
- **Goal:** separate invalid records, publish clean orders as Parquet, explain quality issues, and require a human decision in the orchestration workflow.
- **Result:** 12 input records → **7 clean orders**, **2 quarantined records**, and **3 excluded orders**. Athena confirmed **$799.74 revenue** and **zero quality issues** in the curated table.
- **Execution date:** October 30, 2026, in the workshop's existing AWS environment.

## Workflow

```mermaid
flowchart TD
    A[12 vendor orders in S3] --> B[Glue ETL + six DQDL rules]
    B --> C[7 valid completed orders: curated Parquet]
    B --> D[2 invalid records: quarantine]
    B --> E[3 pending or cancelled orders: excluded]
    C --> F[Glue crawler: workshop_db.orders]
    F --> G[MWAA: verify files and query Athena]
    G --> H[Bedrock: explain the results]
    H --> I[Human approval: pause, review, approve]
    F --> J[MWAA Serverless: on-demand data profile]
```

- **Glue** validates the input and separates the outputs.
- **The crawler and catalog** give Athena and downstream consumers a shared table.
- **MWAA** coordinates verification, the AI summary, and the approval task.
- **MWAA Serverless** runs a separate profiling workflow that can be triggered through an API.
- The workshop uses manual triggers and writes curated data before the Airflow approval. A separate release-gated extension is included below.

## 1. Studio workspace and AWS resources

- **Workspace:** SageMaker Unified Studio brings the data explorer, Glue jobs, notebooks, SQL editor, and workflows into one project.
- **Configuration:** `AmazonSageMakerAdminIAMExecutionRole` is the domain administration role; `workshop-airflow-env` is the connected provisioned MWAA environment.
- **Input:** `incoming/sample_orders.csv` contains 12 synthetic orders, including a negative quantity and a negative price.
- **Output:** a working Studio project with access to the source data, `workshop-etl-transform`, and the connected Airflow DAG.
- The domain, roles, Glue job, crawler, and provisioned MWAA environment were already present in the workshop account and reused.

<details>
<summary>Workspace configuration and input evidence</summary>

- [Domain administration role](docs/screenshots/00-domain-existing-admin-role.png)
- [Studio project](docs/screenshots/00-studio-project-ready.png)
- [Glue job available in Studio](docs/screenshots/01-studio-glue-job-discovered.png)
- [MWAA environment connection](docs/screenshots/01-mwaa-connected-running.png)
- [Original CSV preview](docs/screenshots/01-raw-sample-orders-csv.png)

</details>

## 2. Glue ETL, quality checks, and quarantine

- **Input:** the 12-row CSV from the raw S3 bucket.
- **Processing:** `workshop-etl-transform` evaluates six DQDL rules, separates invalid records, filters for completed orders, and calculates `total_amount`.
- **Job result:** **Succeeded**, with a reported duration of **1 minute 34 seconds**.
- **Quality result:** **4 rules passed; 2 failed**. The failures identify the deliberately invalid price and quantity.

| Rule | Result | Meaning |
|---|---|---|
| Row count > 0 | Pass | Input contains 12 records |
| Order ID completeness = 1 | Pass | Every record has an order ID |
| Customer ID completeness > 0.95 | Pass | Customer IDs are complete |
| Price > 0 | Fail | Order `1012` has price `-10.00` |
| Quantity > 0 | Fail | Order `1011` has quantity `-2` |
| Column count = 7 | Pass | Input has the expected seven columns |

### Step 1 — Run the Glue job from SMUS

- **Workflow:** Studio → Data processing jobs → `workshop-etl-transform` → Run.
- **Output:** the submitted job finished **Succeeded** in **1m 34s**.

![Glue job submitted from SMUS](docs/screenshots/03-glue-run-started.png)
![Glue job succeeded with run duration](docs/screenshots/04-glue-run-succeeded.png)

### Step 2 — Check the Data Quality tab

- **Output:** six rules evaluated; four passed and two caught negative values.

**Glue Data Quality results — the two failures are expected detections in the source data.**

![Six Glue DQDL outcomes: four passed and two failed](docs/screenshots/05-glue-data-quality-rule-details.png)

- **Curated output:** 7 valid completed orders in `orders/`, stored as Parquet.
- **Quarantine output:** 2 invalid records in `bad-records/`; these do not enter the curated orders table.
- **Status exclusions:** 3 pending/cancelled records are excluded separately from the invalid records.
- **Catalog output:** `workshop-curated-crawler` completed and returned to `READY`; `workshop_db.orders` became available for SQL queries.
- **Why it matters:** a successful ETL run can still detect bad input. The useful result is the clean/quarantine split, rather than every source rule passing.

### Step 3 — Verify output in Data

- **Curated:** `orders/` contains Parquet for seven valid completed orders.
- **Quarantine:** `bad-records/` stores the two records with negative values.
- **Result:** invalid rows are separated from the table consumed by Athena.

![Curated orders Parquet output in Studio Data](docs/screenshots/06-curated-parquet-output.png)
![Quarantined Parquet output in Studio Data](docs/screenshots/07-quarantined-parquet-output.png)

### Step 4 — Run the crawler

- **Workflow:** the notebook starts `workshop-curated-crawler` and waits for completion.
- **Output:** crawler state **READY**; catalog table **workshop_db.orders**.

![Crawler started from the Studio notebook](docs/screenshots/08-crawler-started-notebook.png)
![Crawler READY and orders table available](docs/screenshots/09-crawler-ready-orders-catalog.png)

### Step 5 — Query the clean data in SMUS

- **Output:** **7 records**, **799.74 revenue**; only qualified completed orders contribute to the total.

![Clean-data SQL count and revenue result](docs/screenshots/25-query-record-count-and-revenue.png)


## 3. MWAA orchestration, Bedrock summary, and approval

- **Deployment:** the Studio notebook uploads `agentic_data_pipeline.py` to the existing MWAA DAG bucket.
- **Trigger:** a manual Airflow run starts the four-task workflow.

| Task | Responsibility | Execution result |
|---|---|---|
| `verify_data_exists` | Check for files under curated `orders/` | Success |
| `athena_quality_check` | Query the curated record count and nonpositive amounts | Success |
| `bedrock_summarize_dq` | Generate a plain-English review summary with Nova Lite | Success |
| `human_approval` | Wait for an explicit approval decision | Deferred → approved → success |

**Approval gate — three tasks completed while the final task waited for a decision.**

![Airflow graph showing three successful tasks and deferred human approval](docs/screenshots/13-airflow-three-success-one-deferred.png)

- **AI output:** a summary covering the 12 source records, 7 curated orders, and 2 quarantined records.
- **Approval output:** the Required Actions decision resumed the task; the log recorded `Approved. Proceeding with downstream tasks...`.
- **Final result:** all four tasks succeeded.
- **Baseline limitation:** the workshop Bedrock prompt contains fixed sample counts. The summary is explanatory text; the Airflow approval response is the actual decision.

**After approval — all four tasks completed successfully.**

![DAG after human approval: all four tasks successful](docs/screenshots/15-airflow-approved-success.png)

**Approval log — the task first deferred, then resumed after the decision.**

![Clear approval log showing Deferred and Approved events](docs/screenshots/15-human-approval-resumed-log.png)

### Step 5 — Self-healing analysis

- **Input:** the two quarantined records and their failed quantity/price checks.
- **Bedrock output:** a root-cause hypothesis, proposed PySpark repair code, vendor email draft, and recommended next action.
- **Review finding:** the generated proposal replaced a negative quantity with `0` and a negative price with `0.01`. Zero still fails the quantity rule, and the replacement price has no source justification.
- **Outcome:** the proposal remained advisory, the generated code was not applied, the email was not sent, and the records remained quarantined.
- **Lesson:** generated repair code needs business validation before it can change financial data.

**Self-healing output — generated diagnosis, code proposal, and vendor recommendation.**

![Bedrock root-cause analysis output](docs/screenshots/16-bedrock-root-cause-output.png)
![Generated PySpark repair proposal and vendor draft](docs/screenshots/16-bedrock-self-healing-analysis.png)
![Vendor recommendation output](docs/screenshots/16-bedrock-vendor-recommendation.png)

<details>
<summary>DAG deployment, approval, and Bedrock evidence</summary>

- [Notebook DAG-upload confirmation](docs/screenshots/11-notebook-dag-upload-confirmation.png)
- [Manual Airflow trigger](docs/screenshots/12-airflow-trigger-dialog.png)
- [Approval submitted](docs/screenshots/14-airflow-approval-submitted.png)
- [DAG completed successfully](docs/screenshots/15-airflow-approved-success.png)
- [Generated repair code and notification draft](docs/screenshots/16-bedrock-self-healing-analysis.png)
- [Executed notebook with code and outputs](notebooks/orders-pipeline-crawler-bedrock-serverless.ipynb)

</details>

## 4. On-demand profiling with MWAA Serverless

- **Purpose:** give an agent a compact data profile before it decides how to use a dataset.
- **Query output:** record count, distinct customers, minimum/maximum/average order value, and date range.
- **Deployments:** the same profiling use case was implemented through both the visual editor and notebook/API approach.

| | Studio visual editor | Notebook and API |
|---|---|---|
| Workflow | `ai-data-profiler` | `ai-data-profiler-notebook` |
| Definition | AthenaOperator configured in the editor | Python DAG converted to Serverless YAML |
| Database | `workshop_db` | `workshop_db` |
| Trigger | Manual only | `start_workflow_run` API |
| Execution role | `workshop-mwaa-execution-role` | `workshop-mwaa-execution-role` |
| Result | Success; first run reported 1m 9s | Success; reported 49s |

### Visual editor

- **Configuration:** AthenaOperator task `profile-orders-data`, profiling SQL, `workshop_db`, manual trigger, and the workshop execution role.
- **Output:** a saved Serverless workflow with successful executions.
- Three manual test runs completed successfully; durations were 1m 9s, 51s, and 46s.

**Visual workflow — saved Athena profiling task.**

![Visual workflow canvas with Athena profiling task](docs/screenshots/20-visual-profiler-saved-canvas.png)

**Visual deployment result — the run history confirms successful workflow executions.**

![Successful Serverless visual profiler runs](docs/screenshots/23-visual-profiler-success.png)

**Task output — the visual workflow's AthenaOperator completed successfully.**

![Visual profiler run and successful Athena task](docs/screenshots/24-visual-profiler-task-success.png)

**Actual query results from this workflow — retrieved using the Athena query ID in its task log.**

- **Athena execution ID from the visual task:** `26897c7a-6bfd-4392-ba3a-44af2a2887ff`.
- `get_query_results` returned the values below for that execution. The final Query Editor result screenshot shows the same profiling SQL and values.

![Profiling SQL results matching the visual workflow output](docs/screenshots/27-query-complete-data-profile.png)

- **Result:** 7 records, 4 customers, values 49.99–199.98, average 114.25, and dates 2024-01-15 through 2024-01-19.

### Notebook conversion and API deployment

- **Conversion:** an isolated virtual environment runs the Python-to-YAML DAG converter without changing the notebook kernel's dependencies.
- **Deployment:** generated YAML is uploaded to S3 and used to update the existing `ai-data-profiler-notebook` definition.
- **Execution:** the API starts a run and polls its state through to **SUCCESS**.
- **Output:** run `rYdQ4V7LJTRWY9k` completed with a reported duration of **49 seconds**.
- **Code:** [conversion cell](scripts/notebook_profiler_convert.py), [deployment cell](scripts/notebook_profiler_deploy.py), and [generated definitions](serverless/).

**Notebook deployment result — YAML upload, workflow update, run ID, and final SUCCESS state.**

![Notebook profiler deployment and successful execution](docs/screenshots/22-notebook-deployed-run-success.png)

<details>
<summary>Serverless configuration and conversion evidence</summary>

- [Athena query configuration](docs/screenshots/18-visual-athena-query-configuration.png)
- [Workflow name, trigger, and role](docs/screenshots/19-visual-workflow-name-role-manual-trigger.png)
- [Saved workflow canvas](docs/screenshots/20-visual-profiler-saved-canvas.png)
- [Python-to-YAML conversion output](docs/screenshots/21-notebook-converted-to-yaml.png)

</details>

## 5. End-to-end SQL verification

- **Source:** `workshop_db.orders`, queried from the Studio Query Editor.
- **Checks:** reconcile the curated count and revenue, check for invalid amounts/missing customer IDs, and generate the data profile.
- **Result:** all three queries returned the expected values.

| Check | Actual output |
|---|---|
| Curated records | **7** |
| Revenue | **$799.74** |
| Nonpositive order amounts | **0** |
| Null customer IDs | **0** |
| Unique customers | **4** |
| Minimum / maximum order value | **49.99 / 199.98** |
| Average order value | **114.25** |
| Order date range | **2024-01-15 → 2024-01-19** |

### Query 1 — Record count and revenue

```sql
SELECT COUNT(*) AS total_records,
       ROUND(SUM(total_amount), 2) AS revenue
FROM workshop_db.orders;
```

- **Actual output:** `total_records = 7`, `revenue = 799.74`.

![Athena result: seven orders and 799.74 revenue](docs/screenshots/25-query-record-count-and-revenue.png)

### Query 2 — Data quality

```sql
SELECT COUNT(*) AS total,
       COUNT(CASE WHEN total_amount <= 0 THEN 1 END) AS invalid_amounts,
       COUNT(CASE WHEN customer_id IS NULL THEN 1 END) AS null_customers
FROM workshop_db.orders;
```

- **Actual output:** `total = 7`, `invalid_amounts = 0`, `null_customers = 0`.

![Athena result: seven records, zero invalid amounts, zero null customers](docs/screenshots/26-query-zero-quality-issues.png)

### Query 3 — Data profile

```sql
SELECT COUNT(*) AS total_records,
       COUNT(DISTINCT customer_id) AS unique_customers,
       ROUND(MIN(total_amount), 2) AS min_order,
       ROUND(MAX(total_amount), 2) AS max_order,
       ROUND(AVG(total_amount), 2) AS avg_order,
       MIN(order_date) AS earliest_order,
       MAX(order_date) AS latest_order
FROM workshop_db.orders;
```

- **Actual output:** 7 records; 4 customers; min 49.99; max 199.98; average 114.25; dates 2024-01-15–2024-01-19.

![Profile with count, customers, value ranges, average, and dates](docs/screenshots/27-query-complete-data-profile.png)

- [SQL queries](sql/)
- [Executed notebook](notebooks/orders-pipeline-crawler-bedrock-serverless.ipynb)
- [Verification record and run details](docs/verification.md)
- Screenshots show synthetic workshop data and retain AWS account identifiers; exported source and notebook identifiers are redacted.

## Local extension

- Adds explicit review and release controls around the same sample dataset.
- Produces Parquet, quarantine reasons, excluded rows, six quality results, a profile, an explanation, and artifact checksums.
- Reuses a batch for identical input and policy; changed artifacts fail verification before release.
- Covers malformed numbers, missing fields, duplicate IDs, invalid dates/statuses, and schema drift.
- Includes EventBridge/Lambda, Glue, MWAA, and infrastructure code for a separate AWS deployment. **That extension has not been run end to end in AWS.**

### Run locally

Python 3.11+; the default demo runs without an AWS account.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e '.[dev]'

BATCH=$(agent-ready run data/sample_orders.csv)
agent-ready review "$BATCH"
agent-ready approve "$BATCH" --reviewer "Your Name"
agent-ready release "$BATCH"
pytest -q
```

- **Before approval:** artifacts stay under `artifacts/batches/<batch-id>/`.
- **After approval and release:** consumers receive `artifacts/released/<batch-id>/orders.parquet`.
- **Reject a batch:** `agent-ready reject "$BATCH" --reviewer "Your Name"`.
- Local reviewer names are audit labels; AWS approval uses Airflow access controls.
- **Validation:** 39 automated tests passed; Python compilation and CloudFormation template lint also passed.
- Optional Bedrock summaries use aggregate facts; the default local summary runs offline.

## Notebooks

| Notebook | Purpose |
|---|---|
| **Orders Pipeline — Crawler, Bedrock and Serverless Deployment** | Crawler, catalog checks, DAG upload, self-healing proposal, YAML conversion/deployment, and visual workflow result retrieval |
| **Workshop end-to-end verification** | The three final SQL verification queries in Studio Query Editor |

## Extracted workshop code and modular implementation

- **Recovered from the Glue job's S3 script location:** [original Glue ETL](reference/workshop/transform.py), including the six DQDL rules and curated/quarantine writes.
- **Recovered from the MWAA DAG bucket:** [original Airflow DAG](reference/workshop/agentic_data_pipeline.py), with S3 verification → Athena → Bedrock → human approval. Its account ID is redacted.
- **Downloaded from the raw bucket:** [sample orders](data/sample_orders.csv).
- **Added afterward:** the local package, release gate, tests, Serverless tooling, and separate AWS extension. The recovered scripts retain their executable logic with added explanatory comments; the executed notebook remains historical evidence.

| Module | Responsibility |
|---|---|
| `policy.py` | Input columns, quality rule labels, policy version, decimal money rounding |
| `quality.py` | Validate CSV records and route them to curated, quarantine, or status exclusions |
| `profiling.py` | Calculate count, customer, value, and date-range metadata |
| `explanation.py` | Produce offline or Bedrock review summaries from measured facts |
| `local.py` | Stage files, verify checksums, record decisions, and release approved batches |
| `serverless.py` | Generate/convert the profiler DAG, deploy YAML, and monitor an existing run |
| `core.py` | Preserve the original import interface for existing callers |

- CLI and notebook entry points call the shared modules; importing the notebook scripts no longer starts AWS work.
- To use the maintained notebook cells, install this repository in the notebook kernel with `pip install -e .`, then run conversion and deployment in the same kernel.
- Glue and MWAA deployment entry points remain self-contained because they run in different managed runtimes. The local package is not an implicit dependency of those AWS files.
- Refactored code is validated locally; the workshop event has ended, so this revision was not redeployed to AWS.

## Code map

| Path | Contents |
|---|---|
| [reference/workshop/](reference/workshop/) | Original workshop Glue script and Airflow DAG |
| [notebooks/](notebooks/) | Executed Studio notebook with outputs |
| [scripts/](scripts/) | Serverless conversion and deployment scripts |
| [serverless/](serverless/) | Profiler Python DAG and converted YAML |
| [sql/](sql/) | Verification and profiling queries |
| [data/](data/) | Original synthetic orders CSV |
| [src/agent_ready/](src/agent_ready/) | Local validation, review, and release implementation |
| [glue/](glue/), [dags/](dags/), [infra/](infra/) | Separate AWS extension implementation |
| [tests/](tests/) | Data contract, governance, and replay tests |
| [docs/evidence/](docs/evidence/) | Exported execution results |

- [AWS reproduction guide](docs/aws.md)
- [Project provenance](docs/provenance.md)
- [Resume and interview notes](docs/resume.md)
- Workshop attribution: [NOTICE](NOTICE)
