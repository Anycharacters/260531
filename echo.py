from pathlib import Path
from prefect import flow
from prefect.events import DeploymentEventTrigger
import os

# Ensure environment variables are set within the script for deployment
PREFECT_API_URL_TUNNEL = "http://212.60.4.180:4200/api"
os.environ["PREFECT_API_URL"] = PREFECT_API_URL_TUNNEL
os.environ["PREFECT_API_NO_ETHEREAL_SERVER"] = "true"

@flow(log_prints=True)
def echo(event: object):
    print(f"Received event: {event}")

if __name__ == "__main__":
    print(f"Attempting to deploy echo flow to {os.environ['PREFECT_API_URL']} with work pool 'mypool'...")
    try:
        echo.from_source(
            source=Path(__file__).parent,
            entrypoint="main.py:echo",
        ).deploy(
            name="webhook-echo",
            work_pool_name="YOUR_WORK_QUEUE_NAME", 
            triggers=[
                DeploymentEventTrigger(
                    name="webhook-echo-trigger",
                    expect=["io.debezium.connector.postgresql.DataChangeEvent"],
                    parameters={
                        "event": {
                            "template": "{{ event.payload.data.payload.after }}",
                            "__prefect_kind": "jinja",
                        }
                    },
                )
            ]
        )
        print("Deployment 'webhook-echo' registered successfully.")
    except Exception as e:
        print(f"Error deploying 'webhook-echo': {e}")
