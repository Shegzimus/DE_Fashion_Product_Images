import importlib
from typing import TYPE_CHECKING, Protocol, cast

if TYPE_CHECKING:
    from collections.abc import Callable


class Warehouse(Protocol):
    def load_parquet(self, *, uri: str, table: str) -> int:
        """Replaces ``table`` (``project.dataset.table``) with the Parquet file and returns its
        row count."""
        ...


class _LoadJob(Protocol):
    def result(self) -> object: ...


class _Table(Protocol):
    @property
    def num_rows(self) -> int | None: ...


class _Client(Protocol):
    def load_table_from_uri(
        self, source_uris: str, destination: str, *, job_config: object
    ) -> _LoadJob: ...

    def get_table(self, table: str) -> _Table: ...


class GoogleBigQuery:
    """Loads Parquet from Cloud Storage with Application Default Credentials. The Google client is
    imported lazily here and nowhere else."""

    def __init__(self, project: str | None = None, location: str | None = None) -> None:
        self._module = importlib.import_module("google.cloud.bigquery")
        client_class = cast("Callable[..., _Client]", self._module.Client)
        self._client = client_class(project=project, location=location)

    def load_parquet(self, *, uri: str, table: str) -> int:
        config_class = cast("Callable[..., object]", self._module.LoadJobConfig)
        config = config_class(source_format="PARQUET", write_disposition="WRITE_TRUNCATE")
        self._client.load_table_from_uri(uri, table, job_config=config).result()
        return self._client.get_table(table).num_rows or 0
