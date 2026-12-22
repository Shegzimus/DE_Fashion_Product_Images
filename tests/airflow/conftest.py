import importlib.util
import os
import sys
import tempfile
from pathlib import Path

import pytest

DAGS_FOLDER = Path(__file__).resolve().parents[2] / "airflow" / "dags"

os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-test-"))
os.environ["AIRFLOW__CORE__DAGS_FOLDER"] = str(DAGS_FOLDER)
os.environ["AIRFLOW__CORE__LOAD_EXAMPLES"] = "False"
os.environ["AIRFLOW__CORE__UNIT_TEST_MODE"] = "True"

sys.path.insert(0, str(DAGS_FOLDER))

try:
    airflow_available = importlib.util.find_spec("airflow.sdk") is not None
except ModuleNotFoundError:
    airflow_available = False  # a bare ``airflow`` resolves to this repo's airflow/ folder
if not airflow_available:
    collect_ignore_glob = ["test_*.py"]


@pytest.fixture(scope="session")
def airflow_db() -> None:
    from airflow.utils.db import initdb

    initdb()
