import boto3

glue = boto3.client('glue')

def is_workflow_running(workflow_name):
    response = glue.get_workflow_runs(Name=workflow_name, MaxResults=5)
    for run in response['Runs']:
        if run['Status'] == 'RUNNING':
            return True
    return False

def lambda_handler(event, context):
    workflow_name = "group-3-fs"
    
    if is_workflow_running(workflow_name):
        return {
            'statusCode': 200,
            'body': f"Workflow '{workflow_name}' is already running. Skipping this trigger."
        }
    
    response = glue.start_workflow_run(Name=workflow_name)
    return {
        'statusCode': 200,
        'body': f"Started new workflow run with RunId: {response['RunId']}"
    }
