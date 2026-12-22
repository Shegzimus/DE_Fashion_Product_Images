"""Builds the ML-ready Fashion Product Images dataset from the raw files already on disk.

verify_raw -> parse -> plan batches -> standardize each image batch (one mapped task per batch)
-> curate (quality rules, quarantine, splits, labels) -> export -> validate -> publish (optional).
Every stage is idempotent, so a rerun skips whatever is up to date. Raw data is only downloaded
when the ``allow_download`` param is set.
"""

from collections.abc import Mapping
from datetime import timedelta

from airflow.sdk import DAG, Asset, Param, chain, task
from airflow.sdk.definitions.param import ParamsDict
from pydantic import BaseModel, ConfigDict

IMAGE_BATCH_PARALLELISM = 6
DATASET_ASSET = Asset(
    name="fashion-product-images-ml",
    uri="file:///opt/airflow/data/processed/fashion-product-images-ml",
)


class RunParams(BaseModel):
    model_config = ConfigDict(frozen=True)

    allow_download: bool = False
    force: bool = False
    limit: int | None = None
    publish: bool = False
    bigquery: bool = False


def run_params(params: Mapping[str, object] | None) -> RunParams:
    return RunParams.model_validate(dict(params or {}))


with DAG(
    dag_id="fashion_ml_dataset",
    schedule=None,
    catchup=False,
    tags=["fashion", "ml-dataset"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    params=ParamsDict(
        {
            "allow_download": Param(
                default=False,
                type="boolean",
                description="Fetch from Kaggle if raw data is missing",
            ),
            "force": Param(default=False, type="boolean", description="Rebuild every stage"),
            "publish": Param(
                default=False,
                type="boolean",
                description="Upload the dataset to Cloud Storage (needs FASHION_GCS_BUCKET)",
            ),
            "bigquery": Param(
                default=False,
                type="boolean",
                description="With publish, also load metadata tables into BigQuery",
            ),
            "limit": Param(
                default=None,
                type=["null", "integer"],
                description="Only process the first N images",
            ),
        }
    ),
    doc_md=__doc__,
) as dag:

    @task
    def verify_raw(params: Mapping[str, object] | None = None) -> dict[str, int]:
        from fashion_dataset.config import Settings
        from fashion_dataset.ingest import verify_raw as verify

        manifest = verify(Settings(), allow_download=run_params(params).allow_download)
        return {"style_files": manifest.style_json_count, "images": manifest.image_count}

    @task
    def parse(params: Mapping[str, object] | None = None) -> dict[str, int]:
        from fashion_dataset.config import Settings
        from fashion_dataset.ingest import verify_raw as verify
        from fashion_dataset.pipeline import run_parse

        settings = Settings()
        summary = run_parse(settings, verify(settings), force=run_params(params).force)
        return {"products": summary.products, "failures": summary.failures}

    @task
    def plan_image_batches(params: Mapping[str, object] | None = None) -> list[int]:
        from fashion_dataset.config import Settings
        from fashion_dataset.pipeline import prepare_image_batches

        options = run_params(params)
        count = prepare_image_batches(Settings(), force=options.force, limit=options.limit)
        return list(range(count))

    @task(max_active_tis_per_dag=IMAGE_BATCH_PARALLELISM)
    def process_image_batch(index: int, params: Mapping[str, object] | None = None) -> int:
        from fashion_dataset.config import Settings
        from fashion_dataset.ingest import verify_raw as verify
        from fashion_dataset.pipeline import run_image_batch

        settings = Settings()
        summary = run_image_batch(settings, verify(settings), index, limit=run_params(params).limit)
        return summary.errors

    @task
    def curate(params: Mapping[str, object] | None = None) -> dict[str, int]:
        from fashion_dataset.config import Settings
        from fashion_dataset.pipeline import run_curate

        summary = run_curate(Settings(), force=run_params(params).force)
        return {"kept": summary.kept, "quarantined": summary.quarantined}

    @task
    def export(params: Mapping[str, object] | None = None) -> str:
        from fashion_dataset.config import Settings
        from fashion_dataset.export import run_export

        summary = run_export(Settings(), force=run_params(params).force)
        return str(summary.path)

    @task(outlets=[DATASET_ASSET])
    def validate() -> int:
        from fashion_dataset.config import Settings
        from fashion_dataset.export import dataset_dir
        from fashion_dataset.validate import validate_dataset

        result = validate_dataset(dataset_dir(Settings()))
        if not result.ok:
            raise ValueError("; ".join(result.problems))
        return result.rows

    @task
    def publish(params: Mapping[str, object] | None = None) -> int:
        from fashion_dataset.adapters.bigquery import GoogleBigQuery
        from fashion_dataset.adapters.gcs import GoogleCloudStorage
        from fashion_dataset.config import Settings
        from fashion_dataset.publish.run import check_publish_config, run_publish

        options = run_params(params)
        if not options.publish:
            return 0
        settings = Settings()
        check_publish_config(settings, bigquery=options.bigquery)
        warehouse = (
            GoogleBigQuery(settings.gcp_project, settings.bq_location) if options.bigquery else None
        )
        return run_publish(settings, GoogleCloudStorage(settings.gcp_project), warehouse).files

    batches = plan_image_batches()
    chain(
        verify_raw(),
        parse(),
        batches,
        process_image_batch.expand(index=batches),  # pyright: ignore[reportUnknownMemberType]
        curate(),
        export(),
        validate(),
        publish(),
    )
