"""Per-object Glue 4 ETL with DQDL metrics and complete record accounting.

Stage output only. The Airflow approval task controls publication.
"""

# JSON keeps the evidence report readable by both Airflow tasks and reviewers.
import json

# Validate the batch identifier before allowing it into storage paths.
import re

# Take deployment-specific settings from Glue arguments rather than hardcoding an account.
import sys

# Use the job role through the AWS credential chain; no credentials belong in this file.
import boto3

# Use the managed Glue runtime so DQ publishing and Spark processing share a context.
from awsglue.context import GlueContext

# DQ evaluation expects a Glue DynamicFrame; keep conversion at that boundary.
from awsglue.dynamicframe import DynamicFrame

# Glue job bookkeeping should finish only after output and evidence are written.
from awsglue.job import Job

# Require named job arguments so a missing deployment setting fails early.
from awsglue.utils import getResolvedOptions

# Publish real DQDL evaluation results instead of claiming row filters alone are Glue DQ.
from awsgluedq.transforms import EvaluateDataQuality

# Reuse the managed Spark context instead of starting a competing Spark application.
from pyspark.context import SparkContext

# Keep validation distributed; collecting vendor rows on the driver would limit scale.
from pyspark.sql import functions as F

# Detect duplicate order IDs across the batch rather than trusting input ordering.
from pyspark.sql.window import Window

# Require source identity as well as destination buckets so each run has an explicit input.
args = getResolvedOptions(sys.argv, ["JOB_NAME", "RAW_BUCKET", "SOURCE_KEY", "SOURCE_ETAG",

                                    # Separate reviewable candidate data from quarantine; neither path is a released table.
                                    "STAGING_BUCKET", "QUARANTINE_BUCKET", "BATCH_ID"])

# Use the event-derived identity consistently across snapshots, outputs, and review evidence.
batch = args["BATCH_ID"]

# Restrict identifiers to the expected digest format before constructing batch paths.
if not re.fullmatch(r"[a-f0-9]{20}", batch):

    # Reject malformed identity rather than creating ambiguous or unexpected object prefixes.
    raise ValueError("BATCH_ID must be a 20-character hexadecimal digest")

# All S3 operations use this job role, keeping access outside the data-processing logic.
s3 = boto3.client("s3")

# Give this batch a stable input location instead of repeatedly reading a mutable vendor key.
snapshot = f"snapshots/{batch}.csv"
# An S3 key can be overwritten between the event and job start. Process a
# conditional snapshot so the batch cannot silently refer to different bytes.
# A failed condition requires investigation/new processing, not an unguarded copy.

# Copy into the raw bucket so a later overwrite of the incoming key cannot change this run’s input.
s3.copy_object(Bucket=args["RAW_BUCKET"], Key=snapshot,

               # Copy only the object named by the triggering event, not every file in the incoming prefix.
               CopySource={"Bucket": args["RAW_BUCKET"], "Key": args["SOURCE_KEY"]},

               # Require the event’s ETag; a changed source must fail rather than process unrelated bytes.
               CopySourceIfMatch=args["SOURCE_ETAG"])

# Share the managed Spark runtime with Glue rather than introducing a second execution environment.
context = GlueContext(SparkContext.getOrCreate())

# Use Spark for the row transformations while retaining Glue for DQ integration.
spark = context.spark_session

# Keep job lifecycle tracking separate from the transformation results.
job = Job(context)

# Associate the run with its resolved configuration before processing the snapshot.
job.init(args["JOB_NAME"], args)

# Treat malformed CSV as a run failure; permissive parsing could silently change record accounting.
raw = spark.read.option("header", True).option("mode", "FAILFAST").csv(f"s3://{args['RAW_BUCKET']}/{snapshot}")

# Make the expected vendor schema explicit so upstream changes require a deliberate contract revision.
fields = ["order_id", "customer_id", "product_name", "quantity", "price", "order_date", "status"]

# Require the expected ordered columns; this sample favors contract visibility over schema flexibility.
if raw.columns != fields:

    # Stop before transformation when field meaning cannot be trusted.
    raise ValueError(f"Unexpected schema: {raw.columns}")

# Normalize surrounding whitespace so accidental padding does not create different IDs or statuses.
raw = raw.select(*[F.trim(F.col(c)).alias(c) for c in fields])

# Use numeric types for DQ comparisons, while preserving raw strings for stricter row validation below.
typed = raw.withColumn("price", F.col("price").cast("decimal(18,2)")).withColumn("quantity", F.col("quantity").cast("int"))

# Keep all six workshop DQDL rules together; the literal below stays unchanged to preserve evaluation behavior.
rules = '''Rules = [RowCount > 0, Completeness "order_id" = 1.0,
Completeness "customer_id" > 0.95, ColumnValues "price" > 0,
ColumnValues "quantity" > 0, ColumnCount = 7]'''

# Evaluate dataset-level quality for evidence; individual row routing is a separate decision.
dq = EvaluateDataQuality.apply(

    # Adapt the typed Spark data at the DQ boundary rather than rewriting the whole pipeline around DynamicFrames.
    frame=DynamicFrame.fromDF(typed, context, "orders"), ruleset=rules,

    # Use a consistent evaluation context so the job’s DQ results can be located in the console.
    publishing_options={"dataQualityEvaluationContext": "agent-ready-orders",

                        # Publish metrics so quality regressions can be monitored beyond Spark logs.
                        "enableDataQualityCloudWatchMetrics": True,

                        # Retain per-rule outcomes for the Data quality tab and later review.
                        "enableDataQualityResultsPublishing": True})
# DQDL publishes dataset-level evidence; row routing needs a separate contract.
# Validate original strings before casting: Spark could truncate a fractional
# quantity or round a price, making corrupt input appear valid after conversion.
# Preserve those records for correction instead of inventing acceptable values.

# Accept only positive-price syntax with at most two decimal places; do not repair monetary inputs silently.
valid = (F.col("price").rlike(r"^\d+(\.\d{1,2})?$") &

         # Reject fractional or signed quantity strings before a cast could truncate or normalize them.
         F.col("quantity").rlike(r"^\d+$") &

         # Require a positive representable price; syntactically numeric zero still violates the order policy.
         (F.col("price").cast("decimal(18,2)") > 0) &

         # Require a positive representable integer so invalid or overflowing quantities cannot enter curated output.
         (F.col("quantity").cast("int") > 0) &

         # Require identifiers because anonymous or untraceable orders cannot support reliable downstream decisions.
         (F.length("order_id") > 0) & (F.length("customer_id") > 0) &

         # Require product context and a parseable date instead of publishing incomplete orders.
         (F.length("product_name") > 0) & F.to_date("order_date", "yyyy-MM-dd").isNotNull() &

         # Accept only known statuses; an unexpected vendor status needs review rather than an assumed interpretation.
         F.col("status").isin("completed", "pending", "cancelled"))

# Count every occurrence of an ID; selecting a first or last duplicate would invent an authority rule.
classified = raw.withColumn("id_count", F.count("*").over(Window.partitionBy("order_id")))

# Treat unknown/null validation outcomes as invalid, and cache the shared classification for repeated actions.
classified = classified.withColumn("row_valid", F.coalesce(valid & (F.col("id_count") == 1), F.lit(False))).cache()

# Preserve invalid rows for correction; a generic error label avoids pretending this predicate identifies a specific failed rule.
bad = classified.filter(~F.col("row_valid")).drop("id_count", "row_valid").withColumn("quality_error", F.lit("row_contract_violation"))

# Keep valid non-completed orders separate so status exclusions do not inflate the quality-error count.
excluded = classified.filter(F.col("row_valid") & (F.col("status") != "completed")).drop("id_count", "row_valid")

# Only completed, valid orders contribute to the curated dataset and revenue.
clean = classified.filter(F.col("row_valid") & (F.col("status") == "completed")).drop("id_count", "row_valid")

# Cast after row validation so Spark conversion cannot conceal a source-format violation.
clean = clean.withColumn("price", F.col("price").cast("decimal(18,2)")).withColumn("quantity", F.col("quantity").cast("int"))

# Store money as decimal cents so revenue avoids binary floating-point drift.
clean = clean.withColumn("total_amount", (F.col("price") * F.col("quantity")).cast("decimal(18,2)"))

# Reconcile all destinations against the source count before claiming the batch is complete.
counts = {"input_records": raw.count(), "curated_records": clean.count(),

          # Track invalid records separately from business-status exclusions so both causes remain visible.
          "quarantined_records": bad.count(), "excluded_records": excluded.count()}

# Require exactly one destination per source record; silent loss or overlap invalidates the run.
if counts["input_records"] != sum(counts[k] for k in ("curated_records", "quarantined_records", "excluded_records")):

    # Fail before writing candidate outputs when the accounting invariant is broken.
    raise ValueError("Record accounting mismatch")

# An empty curated batch cannot provide a useful candidate for downstream approval.
if not counts["curated_records"]:

    # Stop rather than publish an empty dataset as a successful business result.
    raise ValueError("No eligible records")

# Stage under a batch-specific prefix; the separate approval task governs release to consumers.
base = f"s3://{args['STAGING_BUCKET']}/batches/{batch}"

# Parquet supports multiple query engines; overwrite makes a retry replace this batch instead of appending duplicates.
clean.write.mode("overwrite").parquet(base + "/orders/")

# Keep rejected records outside the candidate prefix so catalog consumers do not accidentally query them.
bad.write.mode("overwrite").parquet(f"s3://{args['QUARANTINE_BUCKET']}/batches/{batch}/bad-records/")

# Retain excluded records for reconciliation instead of silently dropping them from the audit trail.
excluded.write.mode("overwrite").parquet(f"s3://{args['QUARANTINE_BUCKET']}/batches/{batch}/excluded/")

# Bind measured counts to the same batch identity that Airflow will review.
report = {**counts, "batch_id": batch,

          # Measure revenue from the actual curated DataFrame rather than from expected workshop numbers.
          "revenue": str(clean.agg(F.sum("total_amount")).first()[0]),

          # Persist real DQ outcomes alongside row counts; neither is a substitute for the other.
          "rules": [r.asDict() for r in dq.toDF().collect()]}

# Store evidence beside candidate data so the reviewer and orchestration use the same batch report.
s3.put_object(Bucket=args["STAGING_BUCKET"], Key=f"batches/{batch}/report.json",

               # Serialize decimal/report values without losing the report to unsupported JSON types; label it for API consumers.
               Body=json.dumps(report, default=str), ContentType="application/json")

# Release cached intermediates once all Spark actions finish so they do not occupy executor memory unnecessarily.
classified.unpersist()

# Mark completion only after candidate outputs and the report have been successfully written.
job.commit()
