"""Recovered workshop Glue job; explanatory comments added after extraction.

Glue runs this file with the bucket arguments supplied by the job configuration.
DQDL publishes dataset-level rule outcomes; the filters below route individual
records. The executable workshop logic is preserved for provenance.
"""
import sys
from awsglue.transforms import *
from awsglue.dynamicframe import DynamicFrame
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality
# Resolve environment-specific buckets at runtime; do not embed credentials.
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'RAW_BUCKET', 'CURATED_BUCKET', 'QUARANTINE_BUCKET'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)
raw_bucket = args['RAW_BUCKET']
curated_bucket = args['CURATED_BUCKET']
quarantine_bucket = args['QUARANTINE_BUCKET']
# Read raw data as DynamicFrame
raw_dyf = glueContext.create_dynamic_frame.from_options(
    connection_type="s3",
    format="csv",
    connection_options={"paths": [f"s3://{raw_bucket}/incoming/"], "recurse": True},
    format_options={"withHeader": True, "separator": ","}
)
# CSV columns are read as strings by default. Cast numeric columns so data quality evaluation can run against numbers.
raw_df = raw_dyf.toDF()
raw_df = raw_df.withColumn("price", raw_df["price"].cast("double"))
raw_df = raw_df.withColumn("quantity", raw_df["quantity"].cast("int"))
typed_dyf = DynamicFrame.fromDF(raw_df, glueContext, "typed_dyf")
# AWS Glue Data Quality - Evaluate rules using DQDL
dq_ruleset = """
    Rules = [
        RowCount > 0,
        Completeness "order_id" = 1.0,
        Completeness "customer_id" > 0.95,
        ColumnValues "price" > 0,
        ColumnValues "quantity" > 0,
        ColumnCount = 7
    ]
"""
dq_results = EvaluateDataQuality.apply(
    frame=typed_dyf,
    ruleset=dq_ruleset,
    publishing_options={
        "dataQualityEvaluationContext": "workshop-etl-dq",
        "enableDataQualityCloudWatchMetrics": True,
        "enableDataQualityResultsPublishing": True
    }
)
# Get pass/fail results
dq_results_df = dq_results.toDF()
dq_results_df.show(truncate=False)
# Aggregate DQ results do not automatically split rows. These explicit filters
# reproduce the workshop row policy. Pending/cancelled valid rows are excluded.
# Baseline limitation: null/unparseable numerics are not explicitly quarantined.
valid_df = raw_df.filter((raw_df.status == "completed") & (raw_df.price > 0) & (raw_df.quantity > 0))
invalid_df = raw_df.filter((raw_df.price <= 0) | (raw_df.quantity <= 0))
# Transform valid data
transformed_df = valid_df.withColumn("total_amount", valid_df.quantity * valid_df.price)
# Parquet lets Athena and other engines read the same curated output without
# maintaining engine-specific copies. Overwrite keeps this small workshop rerunnable;
# it does not preserve batch history and is not a production retention strategy.
transformed_df.write.mode("overwrite").parquet(f"s3://{curated_bucket}/orders/")
# Write bad data to quarantine bucket
if invalid_df.count() > 0:
    invalid_df.write.mode("overwrite").parquet(f"s3://{quarantine_bucket}/bad-records/")
    print(f"⚠️ Quarantined {invalid_df.count()} bad records")
print(f"✅ Written {transformed_df.count()} valid records to curated bucket")
job.commit()
