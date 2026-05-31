
import time, os
from prefect import flow
import datetime

from prefect import flow, task

# os.environ["PREFECT_API_URL"] = "http://212.60.4.180:4200/api"
# os.environ["PREFECT_API_NO_ETHEREAL_SERVER"] = "true"

def generate_flow_run_name():
    date = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=4)))
    return f"{date.isoformat(timespec='seconds')}-is-a-nice-day"

@task
def say_hello(name):
    print(f"hello {name}")

@flow(log_prints=True, name="da_flow_name", description="da_flow_description", flow_run_name=generate_flow_run_name)
def da_flow_function(to: str, message: str = "Stop goofing off!"):
    say_hello(to)
    print(f"Sending email to {to} with message: {message}")
    return f"Sending email to {to} with message: {message}"
