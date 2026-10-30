# AWS reproduction

## Reproduce the completed workshop profiler

The existing workshop provisions S3 buckets, `workshop_db.orders`, an MWAA
environment, IAM roles and SageMaker Unified Studio. This repository preserves
the original Glue and DAG code under `reference/workshop/` for comparison.

With that environment and normal short-lived AWS credentials:

```bash
python scripts/deploy_profiler.py --region us-east-1
```

The script installs the AWS workshop's Python-to-YAML converter in an isolated
environment, creates `ai-data-profiler-notebook`, starts a run and checks its final
state. It refuses to overwrite an existing workflow. Inspect an existing workflow
or choose `--name another-profiler` deliberately before creating another one.
Generated YAML and API results go to ignored `artifacts/serverless/`.

The Serverless profiler is read-only: Athena writes query results to
`profiling-results/`. It does not inherit the traditional DAG's human-approval
operator. Use SMUS → Workflows to inspect it, or the `mwaa-serverless` boto3 API.

## Deploy the event-driven extension

This path is supplied as code, separate from the verified workshop deployment.
It requires an existing MWAA Airflow 3.2.1 environment and its execution-role name.
The template creates data buckets, a bounded Glue job, candidate/released Glue
databases, an Athena workgroup, EventBridge/Lambda triggering and a failure queue.
It also attaches a pipeline policy to the specified existing MWAA execution role.
It does not provision MWAA networking or SageMaker Unified Studio.

AWS CLI and AWS SAM CLI are prerequisites. Review `infra/template.json`, then:

```bash
sam validate --lint --template-file infra/template.json
sam build --template-file infra/template.json
sam deploy --guided --capabilities CAPABILITY_IAM
```

Use a stack name such as `agent-ready` and a `ProjectName` containing lowercase
letters, digits and underscores. Supply the existing MWAA environment and role.
The template's default Bedrock permissions are for the Nova Lite inference profile;
changing model families also requires changing that policy. Model availability
and authorization depend on your account and region.

After deployment:

1. Get stack outputs with `aws cloudformation describe-stacks --stack-name agent-ready`.
2. Upload `glue/transform.py` to `s3://<CodeBucket>/scripts/transform.py`.
3. In Airflow, create JSON variable `agent_ready_config` using the exact
   `AirflowVariable` stack output. No configuration is read during DAG parsing.
4. Upload `dags/agent_ready_orders.py` to the existing MWAA DAG bucket/prefix.
   Confirm the Amazon provider supplies GlueJobOperator and AthenaOperator and
   the standard provider supplies ApprovalOperator. Check import errors, then
   unpause `agent_ready_orders`.
5. Upload `data/sample_orders.csv` to `s3://<RawBucket>/incoming/orders.csv`.
6. Observe Glue → candidate registration → Athena → Bedrock → deferred approval.
   Review the actual metrics in the approval body and approve or reject in Airflow.
7. After approval, query `<ReleasedDatabase>.orders_<batch-id>`. Check that
   rejected runs have no released catalog entry.

The event handler uses bucket, object key, ETag and version ID to derive a stable
DAG run ID. Duplicate EventBridge deliveries resolve to the same run, including
MWAA's HTTP 409 exception path. The Glue job takes a conditional snapshot: if the
source key changed after the event, it fails rather than processing the newer file
under the old event. Snapshots are outside `incoming/` and cannot retrigger ETL.

## Governance and operations

Give consumer roles read access only to the released bucket and released catalog.
The candidate and quarantine stores are for engineers and the orchestration role.
Apply Lake Formation grants if your organization manages the catalog through it.
Airflow handles reviewer identity and audit events; use your organization's RBAC
to control who can approve and who can edit DAGs/configuration.

The AWS extension compares object ETags and the report hash after approval and
uses conditional copies. Catalog registration follows successful copying. It
does not implement S3 Object Lock or transactional snapshots: privileged writers
must not modify released objects. One Glue table per batch suits this portfolio;
production systems should add retention and a deliberate Iceberg/partition model.
Parquet is a columnar file format, not an open transactional table format.

Monitor the Lambda failure queue, Glue failures, Airflow import/task failures and
approval timeouts. Approval defaults to rejection after 24 hours. Athena workgroup
scans are capped at 1 GB/query, Glue at two G.1X workers and 15 minutes. Existing
MWAA continues to incur its normal environment charges; local mode incurs none.

## Cleanup

The workshop account is temporary. Preserve evidence and source before it ends.
For a personal account, disable incoming events and review active runs before
deleting infrastructure. The extension retains its buckets on stack deletion so
data is not silently discarded. Remove retained data/buckets only after reviewing
what must be kept. Do not remove shared MWAA, IAM or SMUS resources as part of
this project's cleanup.

References: [workshop](https://catalog.us-east-1.prod.workshops.aws/event/dashboard/en-US/workshop/introduction),
[MWAA REST/IAM](https://docs.aws.amazon.com/mwaa/latest/userguide/access-policies.html),
[Airflow HITL operator](https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/_api/airflow/providers/standard/operators/hitl/index.html).
