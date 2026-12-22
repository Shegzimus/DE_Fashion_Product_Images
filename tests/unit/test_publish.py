import sys
import types
from pathlib import Path

import pytest

from fashion_dataset.adapters.bigquery import GoogleBigQuery
from fashion_dataset.adapters.gcs import GoogleCloudStorage
from fashion_dataset.cli import main
from fashion_dataset.config import Settings
from fashion_dataset.export import dataset_dir, run_export
from fashion_dataset.ingest import verify_raw
from fashion_dataset.pipeline import run_curate, run_images, run_parse
from fashion_dataset.publish.bigquery import BigQueryTarget, load_metadata_tables
from fashion_dataset.publish.gcs import InvalidDatasetError, object_prefix, publish_dataset
from fashion_dataset.publish.run import PublishConfigError, run_publish
from tests.fixture_data import FixtureInfo


class FakeStore:
    def __init__(self) -> None:
        self.uploads: list[tuple[Path, str, str]] = []

    def upload(self, local_path: Path, bucket: str, object_name: str) -> None:
        self.uploads.append((local_path, bucket, object_name))


class FakeWarehouse:
    def __init__(self) -> None:
        self.loads: list[tuple[str, str]] = []

    def load_parquet(self, *, uri: str, table: str) -> int:
        self.loads.append((uri, table))
        return len(self.loads) * 10


@pytest.fixture
def built(settings: Settings, raw_dataset: FixtureInfo) -> Settings:
    assert raw_dataset
    manifest = verify_raw(settings)
    run_parse(settings, manifest)
    run_images(settings, manifest)
    run_curate(settings)
    run_export(settings)
    return settings


def _configured(settings: Settings) -> Settings:
    return Settings(
        data_dir=settings.data_dir,
        image_size=settings.image_size,
        gcs_bucket="lake",
        gcp_project="proj",
    )


def test_every_file_is_uploaded_with_the_manifest_last(built: Settings) -> None:
    store = FakeStore()
    directory = dataset_dir(built)
    result = publish_dataset(directory, store, bucket="lake")
    names = [name for _, _, name in store.uploads]
    assert names[-1] == "fashion-product-images-ml/v1.0.0/manifest.json"
    assert "fashion-product-images-ml/v1.0.0/metadata/products.parquet" in names
    assert {bucket for _, bucket, _ in store.uploads} == {"lake"}
    assert result.uris[0] == f"gs://lake/{names[0]}"
    assert len(result.uris) == len(names)
    assert object_prefix(directory) == "fashion-product-images-ml/v1.0.0"


def test_an_invalid_dataset_is_never_uploaded(built: Settings) -> None:
    directory = dataset_dir(built)
    (directory / "stats.json").write_text("{}")
    store = FakeStore()
    with pytest.raises(InvalidDatasetError, match=r"stats\.json"):
        publish_dataset(directory, store, bucket="lake")
    assert store.uploads == []


def test_metadata_tables_go_to_the_right_datasets_and_are_replaced() -> None:
    warehouse = FakeWarehouse()
    target = BigQueryTarget(project="proj", staging_dataset="stg", warehouse_dataset="wh")
    rows = load_metadata_tables(warehouse, target, bucket="lake", prefix="ds/v1")
    assert rows["stg.attributes"] == 10
    assert set(rows) == {
        "stg.attributes",
        "stg.image_urls",
        "stg.sizes",
        "stg.raw_json",
        "wh.products",
        "wh.quarantine",
    }
    assert ("gs://lake/ds/v1/metadata/products.parquet", "proj.wh.products") in warehouse.loads


def test_run_publish_uploads_then_optionally_loads_bigquery(built: Settings) -> None:
    settings = _configured(built)
    store, warehouse = FakeStore(), FakeWarehouse()
    only_storage = run_publish(settings, store)
    assert only_storage.tables == {}
    assert only_storage.destination == "gs://lake/fashion-product-images-ml/v1.0.0"
    with_bigquery = run_publish(settings, store, warehouse)
    assert len(with_bigquery.tables) == 6
    assert len(warehouse.loads) == 6


def test_publishing_needs_explicit_configuration(built: Settings) -> None:
    with pytest.raises(PublishConfigError, match="FASHION_GCS_BUCKET"):
        run_publish(built, FakeStore())
    bucket_only = Settings(data_dir=built.data_dir, gcs_bucket="lake")
    with pytest.raises(PublishConfigError, match="FASHION_GCP_PROJECT"):
        run_publish(bucket_only, FakeStore(), FakeWarehouse())


def test_cli_publish_reports_missing_configuration(
    built: Settings, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("FASHION_GCS_BUCKET", raising=False)
    assert main(["--data-dir", str(built.data_dir), "publish"]) == 1
    assert "FASHION_GCS_BUCKET" in capsys.readouterr().err


def test_cli_publish_uses_the_google_adapters(
    built: Settings, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    store, warehouse = FakeStore(), FakeWarehouse()
    monkeypatch.setenv("FASHION_GCS_BUCKET", "lake")
    monkeypatch.setenv("FASHION_GCP_PROJECT", "proj")

    def make_store(project: str | None) -> FakeStore:
        assert project == "proj"
        return store

    def make_warehouse(project: str | None, location: str | None) -> FakeWarehouse:
        assert (project, location) == ("proj", None)
        return warehouse

    monkeypatch.setattr("fashion_dataset.cli.GoogleCloudStorage", make_store)
    monkeypatch.setattr("fashion_dataset.cli.GoogleBigQuery", make_warehouse)
    argv = ["--data-dir", str(built.data_dir), "publish", "--bigquery"]
    assert main(argv) == 0
    output = capsys.readouterr().out
    assert "to gs://lake/fashion-product-images-ml/v1.0.0" in output
    assert "bigquery de_dataset_warehouse.products: 50 rows" in output
    assert store.uploads
    assert len(warehouse.loads) == 6


def test_cli_publish_explains_a_missing_google_package(
    built: Settings, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FASHION_GCS_BUCKET", "lake")
    monkeypatch.setitem(sys.modules, "google.cloud.storage", None)
    assert main(["--data-dir", str(built.data_dir), "publish"]) == 1
    assert "google" in capsys.readouterr().err


class FakeBlob:
    def __init__(self, sink: list[tuple[str, str, str]], bucket: str, name: str) -> None:
        self.sink, self.bucket, self.name = sink, bucket, name

    def upload_from_filename(self, filename: str) -> None:
        self.sink.append((self.bucket, self.name, filename))


class FakeBucket:
    def __init__(self, sink: list[tuple[str, str, str]], name: str) -> None:
        self.sink, self.name = sink, name

    def blob(self, blob_name: str) -> FakeBlob:
        return FakeBlob(self.sink, self.name, blob_name)


class FakeStorageClient:
    uploads: list[tuple[str, str, str]] = []  # noqa: RUF012
    project: str | None = None

    def __init__(self, project: str | None = None) -> None:
        FakeStorageClient.project = project

    def bucket(self, bucket_name: str) -> FakeBucket:
        return FakeBucket(FakeStorageClient.uploads, bucket_name)


def _install(monkeypatch: pytest.MonkeyPatch, name: str, **attributes: object) -> None:
    module = types.ModuleType(name)
    module.__dict__.update(attributes)
    for parent in ("google", "google.cloud"):
        monkeypatch.setitem(sys.modules, parent, types.ModuleType(parent))
    monkeypatch.setitem(sys.modules, name, module)


def test_storage_adapter_uploads_through_the_client(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    _install(monkeypatch, "google.cloud.storage", Client=FakeStorageClient)
    GoogleCloudStorage("proj").upload(tmp_path / "a.txt", "lake", "x/a.txt")
    assert FakeStorageClient.project == "proj"
    assert FakeStorageClient.uploads[-1] == ("lake", "x/a.txt", str(tmp_path / "a.txt"))


class FakeJob:
    def result(self) -> object:
        return None


class FakeTable:
    num_rows: int | None = 7


class FakeBigQueryClient:
    calls: list[tuple[str, str, object]] = []  # noqa: RUF012
    created_with: tuple[str | None, str | None] = (None, None)

    def __init__(self, project: str | None = None, location: str | None = None) -> None:
        FakeBigQueryClient.created_with = (project, location)

    def load_table_from_uri(
        self, source_uris: str, destination: str, *, job_config: object
    ) -> FakeJob:
        FakeBigQueryClient.calls.append((source_uris, destination, job_config))
        return FakeJob()

    def get_table(self, table: str) -> FakeTable:
        assert table
        return FakeTable()


class FakeLoadJobConfig:
    def __init__(self, *, source_format: str, write_disposition: str) -> None:
        self.source_format, self.write_disposition = source_format, write_disposition


def test_bigquery_adapter_replaces_the_table_from_parquet(monkeypatch: pytest.MonkeyPatch) -> None:
    _install(
        monkeypatch,
        "google.cloud.bigquery",
        Client=FakeBigQueryClient,
        LoadJobConfig=FakeLoadJobConfig,
    )
    rows = GoogleBigQuery("proj", "EU").load_parquet(uri="gs://b/x.parquet", table="p.d.t")
    assert rows == 7
    assert FakeBigQueryClient.created_with == ("proj", "EU")
    uri, table, config = FakeBigQueryClient.calls[-1]
    assert (uri, table) == ("gs://b/x.parquet", "p.d.t")
    assert isinstance(config, FakeLoadJobConfig)
    assert (config.source_format, config.write_disposition) == ("PARQUET", "WRITE_TRUNCATE")
