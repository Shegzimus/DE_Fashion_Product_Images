from itertools import pairwise

import pytest
from airflow.dag_processing.dagbag import DagBag
from fashion_ml_dataset import dag

from fashion_dataset.config import Settings
from fashion_dataset.export import dataset_dir
from fashion_dataset.validate import validate_dataset
from tests.airflow.conftest import DAGS_FOLDER
from tests.fixture_data import FixtureInfo

DAG_ID = "fashion_ml_dataset"

pytestmark = pytest.mark.filterwarnings("ignore:Cadwyn:DeprecationWarning")


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=DAGS_FOLDER, bundle_path=DAGS_FOLDER)


def test_dags_import_without_errors(dagbag: DagBag) -> None:
    assert dagbag.import_errors == {}
    assert DAG_ID in dagbag.dags


def test_the_dag_is_manual_with_safe_defaults() -> None:
    assert dag.schedule is None
    assert dag.catchup is False
    defaults = {name: param.value for name, param in dag.params.items()}
    assert defaults == {
        "allow_download": False,
        "force": False,
        "limit": None,
        "publish": False,
        "bigquery": False,
    }


def test_stages_run_in_order() -> None:
    order = [
        "verify_raw",
        "parse",
        "plan_image_batches",
        "process_image_batch",
        "curate",
        "export",
        "validate",
        "publish",
    ]
    assert {task.task_id for task in dag.tasks} == set(order)
    for upstream, downstream in pairwise(order):
        assert downstream in dag.get_task(upstream).downstream_task_ids


def test_image_batches_are_mapped_and_bounded() -> None:
    task = dag.get_task("process_image_batch")
    assert "Mapped" in type(task).__name__
    assert task.max_active_tis_per_dag == 6


def test_the_dag_publishes_the_dataset_asset() -> None:
    outlets = dag.get_task("validate").outlets
    assert [asset.name for asset in outlets] == ["fashion-product-images-ml"]


@pytest.mark.usefixtures("airflow_db")
def test_the_whole_dag_builds_the_dataset_from_fixture_data(
    monkeypatch: pytest.MonkeyPatch,
    settings: Settings,
    raw_dataset: FixtureInfo,
) -> None:
    assert raw_dataset
    for name, value in (
        ("DATA_DIR", str(settings.data_dir)),
        ("WORKERS", "1"),
        ("IMAGE_BATCH_SIZE", "15"),
        ("IMAGE_SIZE", "64"),
        ("PARSE_CHUNK_SIZE", "15"),
    ):
        monkeypatch.setenv(f"FASHION_{name}", value)
    run = dag.test()  # pyright: ignore[reportUnknownMemberType]
    assert run.state == "success"
    assert validate_dataset(dataset_dir(settings)).ok


def test_publishing_is_off_by_default_so_a_run_never_touches_the_cloud() -> None:
    assert dag.params["publish"] is False
