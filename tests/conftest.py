import socket
from pathlib import Path
from typing import NoReturn

import pytest

from fashion_dataset.config import Settings
from tests.fixture_data import FixtureInfo, build_raw_dataset

_INTERNET_FAMILIES = {socket.AF_INET, socket.AF_INET6}


@pytest.fixture(autouse=True)
def _block_network(monkeypatch: pytest.MonkeyPatch) -> None:
    """Blocks internet sockets. Unix sockets stay open: the process pool's forkserver needs them."""
    original_connect = socket.socket.connect

    def guarded_connect(self: socket.socket, address: tuple[object, ...] | str) -> None:
        if self.family in _INTERNET_FAMILIES:
            raise RuntimeError("network access is blocked in tests")
        original_connect(self, address)

    def deny(*_args: object, **_kwargs: object) -> NoReturn:
        raise RuntimeError("network access is blocked in tests")

    monkeypatch.setattr(socket.socket, "connect", guarded_connect)
    monkeypatch.setattr(socket, "create_connection", deny)


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(
        data_dir=tmp_path / "data",
        workers=1,
        parse_chunk_size=15,
        image_batch_size=15,
        image_size=64,
    )


@pytest.fixture
def raw_dataset(settings: Settings) -> FixtureInfo:
    return build_raw_dataset(settings.raw_dir)
