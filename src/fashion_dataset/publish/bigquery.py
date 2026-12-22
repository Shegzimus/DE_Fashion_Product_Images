from dataclasses import dataclass
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from fashion_dataset.adapters.bigquery import Warehouse

STAGING_TABLES: Final = ("attributes", "image_urls", "sizes", "raw_json")
WAREHOUSE_TABLES: Final = ("products", "quarantine")


@dataclass(frozen=True, slots=True, kw_only=True)
class BigQueryTarget:
    project: str
    staging_dataset: str
    warehouse_dataset: str


def load_metadata_tables(
    warehouse: Warehouse, target: BigQueryTarget, *, bucket: str, prefix: str
) -> dict[str, int]:
    """Loads each metadata Parquet file into BigQuery, replacing the table, so a rerun gives the
    same result. Returns the row count of every table as ``dataset.table``."""
    plan = (
        *((target.staging_dataset, table) for table in STAGING_TABLES),
        *((target.warehouse_dataset, table) for table in WAREHOUSE_TABLES),
    )
    return {
        f"{dataset}.{table}": warehouse.load_parquet(
            uri=f"gs://{bucket}/{prefix}/metadata/{table}.parquet",
            table=f"{target.project}.{dataset}.{table}",
        )
        for dataset, table in plan
    }
