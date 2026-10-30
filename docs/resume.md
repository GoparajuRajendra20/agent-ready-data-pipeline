# Resume and interview notes

## Suggested project title

**Agent-Ready Data Pipeline | AWS Glue, MWAA, Athena, Bedrock, SageMaker Unified Studio**

## Evidence-backed resume bullets

- Built and extended an AWS workshop pipeline that validates order data with six
  Glue DQDL rules, isolates invalid records, and exposes curated Parquet through
  the Glue Data Catalog and Athena; verified 7 eligible orders and $799.74 revenue
  from a 12-record synthetic dataset.
- Integrated Bedrock explanations and Airflow human approval, completed an
  API-triggered MWAA Serverless profiler, and packaged a reproducible local demo
  with automated data-contract, approval and event-replay tests.

Optional extension bullet after you deploy and verify the extension in AWS:

- Extended ingestion with S3 EventBridge/Lambda triggering, per-batch processing
  and approval-gated publication using infrastructure as code.

Do not claim that last bullet as deployed until the extension's acceptance checks
in `docs/aws.md` pass. This is a synthetic portfolio demonstration, so describe
the test scale honestly rather than extrapolating to production throughput,
financial impact or time saved.

## Explain the design

**Why quality checks for agents?** An autonomous consumer can propagate a negative
price into decisions immediately. The pipeline checks data before exposing it.

**DQDL vs row filtering?** Dataset rules provide measurable quality outcomes;
row-level policy decides which records to quarantine. Passing an aggregate rule
does not guarantee every row is valid. The local implementation retains every
input record in exactly one of three groups.

**Why seven and not ten curated rows?** Two records violate numeric constraints;
three more are pending/cancelled and therefore ineligible for completed-order
analytics. Seven records qualify, yielding $799.74.

**Where does AI fit?** Bedrock explains measured results. It has no authority to
change source values, run generated repair code or approve publication. Negative
values are not automatically flipped to positive because that invents business facts.

**What improved over the workshop?** Fixed prompts became measured summaries,
implicit filtering gained full record accounting, money uses exact decimals,
and the extension separates candidate data from approved consumer data.

**What still needs production engineering?** Load tests, distributed concurrency
controls, immutable storage, schema evolution, centralized reviewer RBAC,
cross-batch deduplication, retention and integration testing in a personal AWS
account. The local checksum gate demonstrates integrity, not protection against a
malicious administrator who can edit both data and manifests.
