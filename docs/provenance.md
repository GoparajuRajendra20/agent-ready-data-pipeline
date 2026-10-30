# Provenance

This project began at the AWS Boston event, “Build Event-Driven Data Pipelines
using SageMaker Unified Studio, Glue, Athena and MWAA.” The participant's original
AWS environment was inspected on October 30, 2026.

## Recovered baseline

- `data/sample_orders.csv` was downloaded from the workshop raw bucket.
- `reference/workshop/transform.py` was downloaded from the Glue job's configured
  script location. The existing Glue 4.0 run succeeded on October 27, 2026.
- `reference/workshop/agentic_data_pipeline.py` was downloaded from the existing
  MWAA DAG bucket. The account ID was replaced with `000000000000`. Later explanatory comments document its fixed-count prompt and approval behavior without changing executable logic.
- The existing Glue catalog registered `workshop_db.orders` with seven rows.
- The latest traditional DAG had succeeded through S3 verification, Athena and
  Bedrock, and was waiting for approval. The approval task subsequently showed
  success at 04:04:38 America/New_York on October 30.
- The initial `mwaa-serverless.list_workflows` response was empty. The missing
  programmatic profiler was then created, run and verified in the same account.

The original DAG's Bedrock prompt contains fixed expected metrics. Its successful
Bedrock task proves an invocation completed, not that the model independently
validated the data. The separate Athena evidence and local reproduction establish
the measured sample results.

Both recovered Python scripts now include explanatory comments; their executable workshop logic is preserved. The maintained local and Serverless code was subsequently split into responsibility-specific modules. The historical executed notebook was not rewritten to imply that the refactored code ran during the event.

## Portfolio additions

The Python package, tests, CI, approval/release model, event handler, per-batch
Glue/Airflow extension, SAM template and deployment documentation were added while
turning the workshop into a reproducible repository. Code was authored with AI
assistance. The workshop remains explicitly attributed rather than presented as
an independently invented architecture.

The source export containing account metadata remains outside this Git repository.
Public evidence has account IDs redacted. No access keys, session cookies, AWS
profiles or workshop login tokens are included.
