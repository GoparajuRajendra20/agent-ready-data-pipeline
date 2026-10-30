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

The existing Glue run and catalog were recovered, and the four-task workshop DAG
was inspected. Its approval task now shows success. The missing
`ai-data-profiler-notebook` Serverless workflow was deployed and completed
successfully on October 30, 2026. The profiler's SQL results and run evidence are
included locally. The extension adds measured summaries, exact decimal money,
explicit release controls, tests, CI and infrastructure as code.

See [AWS reproduction](docs/aws.md), [verification and limits](docs/verification.md),
[project provenance](docs/provenance.md), and [resume/interview notes](docs/resume.md).

## Push to your Git repository

This folder is a standalone Git repository. Create an empty repository on GitHub,
then run from this folder (replace the URL):

Configure your Git author name and email first if they are not already set.

```bash
git add .
git commit -m "Build agent-ready data pipeline portfolio"
git remote add origin https://github.com/YOUR_USERNAME/agent-ready-data-pipeline.git
git push -u origin main
```

Generated data, environments and credentials are ignored. No remote is configured.
The workshop source is attributed in [NOTICE](NOTICE).
