"""Per-object Glue 4 ETL with DQDL metrics and complete record accounting.

Stage output only. The Airflow approval task controls publication.
"""
import json
import re
import sys

import boto3
from awsglue.context import GlueContext
from awsglue.dynamicframe import DynamicFrame
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from awsgluedq.transforms import EvaluateDataQuality
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ["JOB_NAME", "RAW_BUCKET", "SOURCE_KEY", "SOURCE_ETAG",
                                    "STAGING_BUCKET", "QUARANTINE_BUCKET", "BATCH_ID"])
batch = args["BATCH_ID"]
if not re.fullmatch(r"[a-f0-9]{20}", batch):
    raise ValueError("BATCH_ID must be a 20-character hexadecimal digest")
s3 = boto3.client("s3")
snapshot = f"snapshots/{batch}.csv"
# An S3 key can be overwritten between the event and job start. Process a
# conditional snapshot so the batch cannot silently refer to different bytes.
# A failed condition requires investigation/new processing, not an unguarded copy.
s3.copy_object(Bucket=args["RAW_BUCKET"], Key=snapshot,
               CopySource={"Bucket": args["RAW_BUCKET"], "Key": args["SOURCE_KEY"]},
               CopySourceIfMatch=args["SOURCE_ETAG"])
context = GlueContext(SparkContext.getOrCreate())
spark = context.spark_session
job = Job(context)
job.init(args["JOB_NAME"], args)
raw = spark.read.option("header", True).option("mode", "FAILFAST").csv(f"s3://{args['RAW_BUCKET']}/{snapshot}")
fields = ["order_id", "customer_id", "product_name", "quantity", "price", "order_date", "status"]
if raw.columns != fields:
    raise ValueError(f"Unexpected schema: {raw.columns}")
raw = raw.select(*[F.trim(F.col(c)).alias(c) for c in fields])
typed = raw.withColumn("price", F.col("price").cast("decimal(18,2)")).withColumn("quantity", F.col("quantity").cast("int"))
rules = '''Rules = [RowCount > 0, Completeness "order_id" = 1.0,
Completeness "customer_id" > 0.95, ColumnValues "price" > 0,
ColumnValues "quantity" > 0, ColumnCount = 7]'''
dq = EvaluateDataQuality.apply(
    frame=DynamicFrame.fromDF(typed, context, "orders"), ruleset=rules,
    publishing_options={"dataQualityEvaluationContext": "agent-ready-orders",
                        "enableDataQualityCloudWatchMetrics": True,
                        "enableDataQualityResultsPublishing": True})
# DQDL publishes dataset-level evidence; row routing needs a separate contract.
# Validate original strings before casting: Spark could truncate a fractional
# quantity or round a price, making corrupt input appear valid after conversion.
# Preserve those records for correction instead of inventing acceptable values.
valid = (F.col("price").rlike(r"^\d+(\.\d{1,2})?$") &
         F.col("quantity").rlike(r"^\d+$") &
         (F.col("price").cast("decimal(18,2)") > 0) &
         (F.col("quantity").cast("int") > 0) &
         (F.length("order_id") > 0) & (F.length("customer_id") > 0) &
         (F.length("product_name") > 0) & F.to_date("order_date", "yyyy-MM-dd").isNotNull() &
         F.col("status").isin("completed", "pending", "cancelled"))
classified = raw.withColumn("id_count", F.count("*").over(Window.partitionBy("order_id")))
classified = classified.withColumn("row_valid", F.coalesce(valid & (F.col("id_count") == 1), F.lit(False))).cache()
bad = classified.filter(~F.col("row_valid")).drop("id_count", "row_valid").withColumn("quality_error", F.lit("row_contract_violation"))
excluded = classified.filter(F.col("row_valid") & (F.col("status") != "completed")).drop("id_count", "row_valid")
clean = classified.filter(F.col("row_valid") & (F.col("status") == "completed")).drop("id_count", "row_valid")
clean = clean.withColumn("price", F.col("price").cast("decimal(18,2)")).withColumn("quantity", F.col("quantity").cast("int"))
clean = clean.withColumn("total_amount", (F.col("price") * F.col("quantity")).cast("decimal(18,2)"))
counts = {"input_records": raw.count(), "curated_records": clean.count(),
          "quarantined_records": bad.count(), "excluded_records": excluded.count()}
if counts["input_records"] != sum(counts[k] for k in ("curated_records", "quarantined_records", "excluded_records")):
    raise ValueError("Record accounting mismatch")
if not counts["curated_records"]:
    raise ValueError("No eligible records")
base = f"s3://{args['STAGING_BUCKET']}/batches/{batch}"
clean.write.mode("overwrite").parquet(base + "/orders/")
bad.write.mode("overwrite").parquet(f"s3://{args['QUARANTINE_BUCKET']}/batches/{batch}/bad-records/")
excluded.write.mode("overwrite").parquet(f"s3://{args['QUARANTINE_BUCKET']}/batches/{batch}/excluded/")
report = {**counts, "batch_id": batch,
          "revenue": str(clean.agg(F.sum("total_amount")).first()[0]),
          "rules": [r.asDict() for r in dq.toDF().collect()]}
s3.put_object(Bucket=args["STAGING_BUCKET"], Key=f"batches/{batch}/report.json",
               Body=json.dumps(report, default=str), ContentType="application/json")
classified.unpersist()
job.commit()
