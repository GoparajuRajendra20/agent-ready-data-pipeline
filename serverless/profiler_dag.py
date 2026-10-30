from airflow import DAG
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from datetime import datetime
with DAG(dag_id="ai_data_profiler", schedule=None, start_date=datetime(2024,1,1), catchup=False) as dag:
    profile = AthenaOperator(task_id="profile_orders_data", query='SELECT COUNT(*) as total_records, COUNT(DISTINCT customer_id) as unique_customers, ROUND(MIN(total_amount),2) as min_order, ROUND(MAX(total_amount),2) as max_order, ROUND(AVG(total_amount),2) as avg_order, MIN(order_date) as earliest_order, MAX(order_date) as latest_order FROM workshop_db.orders', database="workshop_db", output_location="s3://workshop-curated-data-000000000000/profiling-results/")
