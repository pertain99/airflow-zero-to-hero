"""Chapter 13: DAG callback helpers."""
from airflow.models import Variable
import json, urllib.request

def task_failure_callback(context):
    """Send Slack alert on task failure."""
    task = context.get("task_instance")
    dag_id = task.dag_id
    task_id = task.task_id
    execution_date = context.get("ds")
    log_url = task.log_url

    webhook_url = Variable.get("slack_webhook_url")
    payload = {
        "text": f"🚨 Task Failed!\n*DAG:* {dag_id}\n*Task:* {task_id}\n*Date:* {execution_date}\n<{log_url}|View Logs>",
    }
    req = urllib.request.Request(webhook_url, data=json.dumps(payload).encode(),
                                 headers={"Content-Type": "application/json"})
    urllib.request.urlopen(req)

def dag_success_callback(context):
    """Send Slack notification on DAG success."""
    dag_id = context.get("dag").dag_id
    print(f"✅ DAG {dag_id} completed successfully!")
