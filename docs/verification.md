# Verification record — October 30, 2026

## Existing workshop environment

| Component | Evidence | Result |
|---|---|---|
| Glue ETL | `evidence/aws-glue-run.json` | Glue 4.0, SUCCEEDED, 105 seconds on Oct 27 |
| Glue DQ | `evidence/aws-dq-results.json` | Published DQ result for that Glue run |
| Catalog | Exported Glue table metadata | `workshop_db.orders`, 7 records, Parquet |
| Traditional MWAA | Airflow UI task/run inspection | S3, Athena, Bedrock, approval all succeeded |
| Athena | `evidence/aws-verification.json` | 7 records, 799.74 revenue, 0 invalid amounts, 0 null customers |
| Serverless profiler | `evidence/aws-result.json` | SUCCESS, 45 seconds of reported run duration |
| Profile values | `evidence/aws-profile.csv` | 4 customers; min 49.99; max 199.98; average 114.25 |

The Serverless run started at 04:10:14 and completed at 04:10:59 America/New_York.
It was API-triggered against the existing workshop data; no additional MWAA
environment, SMUS domain or IAM role was provisioned for that run.

## Fresh UI walkthrough

All five stages were exercised again through Studio and Airflow. See the root README for the screenshot sequence. The new Glue run succeeded in 94 seconds; its Data quality tab directly shows all six rules (four passed, price and quantity failed). The crawler returned READY and listed orders. Airflow run `manual__2026-10-30T08:36:00.266283+00:00` paused for approval and then succeeded after approval. Both visual and notebook Serverless profilers succeeded. Notebook run `rYdQ4V7LJTRWY9k` reported SUCCESS in 49 seconds. Three final Studio SQL queries returned the expected count, revenue, zero quality issues, and profile.

The original JSON evidence below predates this fresh walkthrough; screenshots and the executed notebook export provide the new evidence. Screenshots retain account identifiers; exported notebook/source identifiers are redacted. Existing Studio setup and connection were inspected and reused, not recreated.

## Local extension

The original CSV was processed with the installed CLI. Parquet was written and
read back, revenue reconciled using decimals, and explicit test approval/release
completed. `evidence/local-report.json`, `local-profile.json` and `local-review.txt`
are generated outputs. The default local explanation does not call Bedrock.

Automated checks cover the real sample, malformed/schema-drift input, duplicate
IDs, missing fields, invalid numeric/date/status values, rejection, absent
approval, changed artifact detection, repeat decisions, replay idempotency and
aggregate-only Bedrock prompting. See `tests/` and CI for the executable checks.

The SAM/CloudFormation template passes `cfn-lint`. Python source compiles.

## Scope and limits

- The original AWS Glue/MWAA path and the completed AWS Serverless profiler were
  verified in the live workshop account.
- The local extension's quality and release behavior is tested locally.
- The event-driven AWS extension (`infra/`, `glue/`, `dags/`) is implementation
  code for a separate deployment. It has not been integration-tested in AWS;
  passing local tests, compilation and template lint is not a deployment claim.
- Local rules reproduce the six sample DQ outcomes with Python; the local demo
  does not run AWS Glue's DQDL engine or Apache Spark.
- This is a 12-record synthetic demonstration, not a throughput or production
  reliability benchmark. Cross-batch business-key deduplication is not included.
- Local approvals use a supplied reviewer label; AWS approvals rely on Airflow
  RBAC. Checksums detect accidental changes but do not replace access controls.
- AWS account IDs are replaced with `000000000000` in exported source/evidence.
  The generated Serverless YAML is a reference snapshot: regenerate it for a
  different account with `scripts/deploy_profiler.py`.
