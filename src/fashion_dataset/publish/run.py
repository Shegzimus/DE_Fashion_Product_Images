from dataclasses import dataclass
from typing import TYPE_CHECKING

from fashion_dataset.export import dataset_dir
from fashion_dataset.publish.bigquery import BigQueryTarget, load_metadata_tables
from fashion_dataset.publish.gcs import object_prefix, publish_dataset

if TYPE_CHECKING:
    from fashion_dataset.adapters.bigquery import Warehouse
    from fashion_dataset.adapters.gcs import ObjectStore
    from fashion_dataset.config import Settings


class PublishConfigError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True, kw_only=True)
class PublishSummary:
    files: int
    bytes: int
    destination: str
    tables: dict[str, int]


def check_publish_config(settings: Settings, *, bigquery: bool) -> None:
    if not settings.gcs_bucket:
        raise PublishConfigError("Set FASHION_GCS_BUCKET to publish")
    if bigquery and not settings.gcp_project:
        raise PublishConfigError("Set FASHION_GCP_PROJECT to load BigQuery")


def run_publish(
    settings: Settings, store: ObjectStore, warehouse: Warehouse | None = None
) -> PublishSummary:
    """Uploads the built dataset to Cloud Storage and, when a warehouse is given, loads its
    metadata tables into BigQuery. Nothing runs unless the bucket (and project, for BigQuery) are
    configured."""
    check_publish_config(settings, bigquery=warehouse is not None)
    directory = dataset_dir(settings)
    bucket = settings.gcs_bucket or ""
    uploaded = publish_dataset(directory, store, bucket=bucket)
    tables: dict[str, int] = {}
    if warehouse is not None and settings.gcp_project and settings.gcs_bucket:
        tables = load_metadata_tables(
            warehouse,
            BigQueryTarget(
                project=settings.gcp_project,
                staging_dataset=settings.bq_staging_dataset,
                warehouse_dataset=settings.bq_warehouse_dataset,
            ),
            bucket=bucket,
            prefix=object_prefix(directory),
        )
    return PublishSummary(
        files=len(uploaded.uris),
        bytes=uploaded.bytes,
        destination=f"gs://{bucket}/{object_prefix(directory)}",
        tables=tables,
    )
