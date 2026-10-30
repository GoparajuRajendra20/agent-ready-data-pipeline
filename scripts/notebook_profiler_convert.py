# Run as a Python cell in SageMaker Unified Studio.
import boto3, subprocess, os, tempfile, venv
from pathlib import Path

account_id = boto3.client('sts').get_caller_identity()['Account']
curated_bucket = f'workshop-curated-data-{account_id}'
query = '''SELECT COUNT(*) as total_records, COUNT(DISTINCT customer_id) as unique_customers,
ROUND(MIN(total_amount),2) as min_order, ROUND(MAX(total_amount),2) as max_order,
ROUND(AVG(total_amount),2) as avg_order, MIN(order_date) as earliest_order,
MAX(order_date) as latest_order FROM workshop_db.orders'''
profiler_dir = Path(tempfile.mkdtemp(prefix='profiler-evidence-'))
dag_content = f'''from airflow import DAG
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from datetime import datetime
with DAG(dag_id="ai_data_profiler", schedule=None, start_date=datetime(2024,1,1), catchup=False, tags=["serverless", "profiling", "agentic"]) as dag:
    t_profile = AthenaOperator(task_id="profile_orders_data", query={query!r}, database="workshop_db", output_location="s3://{curated_bucket}/profiling-results/")
'''
source = profiler_dir / 'profiler_dag.py'
source.write_text(dag_content)
venv_dir = tempfile.mkdtemp(prefix='dagconv-')
venv.create(venv_dir, with_pip=True, system_site_packages=False)
vpy = os.path.join(venv_dir, 'bin', 'python')
env = {k:v for k,v in os.environ.items() if k not in ('PYTHONPATH','PYTHONHOME')}
env['VIRTUAL_ENV'] = venv_dir
env['PATH'] = os.path.join(venv_dir, 'bin') + os.pathsep + env.get('PATH','')
print('Installing dag-converter in an isolated environment...', flush=True)
subprocess.run([vpy, '-m', 'pip', 'install', '-q', 'fastapi<0.121',
                'python-to-yaml-dag-converter-mwaa-serverless'], check=True, env=env)
result = subprocess.run([vpy, '-m', 'dag_converter.cli', 'convert', str(source),
                         '--output', str(profiler_dir)], capture_output=True, text=True, env=env)
if result.returncode:
    raise RuntimeError(result.stderr + result.stdout)
yaml_content = (profiler_dir / 'ai_data_profiler.yaml').read_text()
print('✅ Converted to YAML')
print(yaml_content[:1200])
