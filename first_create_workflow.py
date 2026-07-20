%%writefile first_create_workflow.py

import time, os
from prefect import flow
import datetime

from prefect import flow, task

os.environ["PREFECT_API_URL"] = "http://pod.run.place:4200/api"
os.environ["PREFECT_API_NO_ETHEREAL_SERVER"] = "true"

def generate_flow_run_name():
    date = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=4)))
    return f"{date.isoformat(timespec='seconds')}-is-a-nice-day"

@task(name="name",
    description="description",
    tags=["strtag"])
def say_hello(name):
    print(f"hello {name}")

from prefect.filesystems import LocalFileSystem
local_file_system_block = LocalFileSystem.load("lfs")

@task(persist_result=True, result_storage=local_file_system_block)
def save_hello(name):
    return f"hello {name}"



from prefect_aws.s3 import S3Bucket
s3_bucket_block = S3Bucket.load("s3-bucket")

@task(persist_result=True, result_storage=s3_bucket_block)
def save_s3(name):
    return f"hello {name}"


@flow(log_prints=True, name="da_flow_name", description="da_flow_description", flow_run_name=generate_flow_run_name)
def da_flow_function(to: str, message: str = "Stop goofing off!"):
    say_hello(to)
    save_hello(to)
    print(f"Sending email to {to} with message: {message}")
    return f"Sending email to {to} with message: {message}"
