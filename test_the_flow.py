import pytest
from prefect.testing.utilities import prefect_test_harness
import sys
import os
sys.path.append(os.path.abspath('.'))

from first_create_workflow import da_flow_function


@pytest.fixture(autouse=True, scope="session")
def prefect_test_fixture():
	with prefect_test_harness():
		yield


def test_my_favorite_flow():
	assert da_flow_function(to="1", message="2") == f"Sending email to 1 with message: 2"
