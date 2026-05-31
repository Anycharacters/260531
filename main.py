from pathlib import Path
from prefect import flow
import os
import asyncio
import nest_asyncio 

nest_asyncio.apply() 

os.environ["PREFECT_API_URL"] = "http://212.60.4.180:4200/api"
os.environ["PREFECT_API_NO_ETHEREAL_SERVER"] = "true"

import sys
sys.path.append(os.path.abspath('.'))

from first_create_workflow import da_flow_function

if __name__ == "__main__":

  async def register_deployment(): 
    try:

        flow_instance = await da_flow_function.afrom_source( 
            source=os.path.abspath('.'),
            entrypoint="first_create_workflow.py:da_flow_function",
        )

        await flow_instance.adeploy( 
            name="at_sprinthost",
            work_pool_name="YOUR_WORK_QUEUE_NAME",
            ignore_warnings=True
        )
    except Exception as e:
        print(f"Error deploying: {e}")

  asyncio.run(register_deployment()) 
