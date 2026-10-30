# Run after notebook_profiler_convert.py in the same notebook kernel.
import json, time
raw_bucket = f'workshop-raw-data-{account_id}'
mwaa_role = f'arn:aws:iam::{account_id}:role/workshop-mwaa-execution-role'
s3 = boto3.client('s3')
s3.put_object(Bucket=raw_bucket, Key='workflows/ai_data_profiler.yaml', Body=yaml_content)
print(f'✅ Uploaded YAML to s3://{raw_bucket}/workflows/')
mwaa = boto3.client('mwaa-serverless')
workflows = []
token = None
while True:
    page = mwaa.list_workflows(**({'NextToken':token} if token else {}))
    workflows += page.get('Workflows', [])
    token = page.get('NextToken')
    if not token:
        break
existing = next((w for w in workflows if w['Name']=='ai-data-profiler-notebook'), None)
if existing:
    workflow_arn = existing['WorkflowArn']
    mwaa.update_workflow(WorkflowArn=workflow_arn,
        DefinitionS3Location={'Bucket':raw_bucket,'ObjectKey':'workflows/ai_data_profiler.yaml'},
        RoleArn=mwaa_role)
    print('✅ Existing notebook workflow updated with converted YAML')
else:
    created = mwaa.create_workflow(Name='ai-data-profiler-notebook',
        DefinitionS3Location={'Bucket':raw_bucket,'ObjectKey':'workflows/ai_data_profiler.yaml'},
        RoleArn=mwaa_role)
    workflow_arn = created['WorkflowArn']
    print('✅ Workflow created:', workflow_arn)
run = mwaa.start_workflow_run(WorkflowArn=workflow_arn)
print('✅ Run started:', run['RunId'], '—', run['Status'], flush=True)
for attempt in range(60):
    details = mwaa.get_workflow_run(WorkflowArn=workflow_arn, RunId=run['RunId'])
    state = details['RunDetail']['RunState']
    if state not in ('STARTING','QUEUED','RUNNING'):
        break
    time.sleep(5)
print('Final workflow state:', state)
print(json.dumps(details['RunDetail'], default=str, indent=2))
assert state == 'SUCCESS', details
