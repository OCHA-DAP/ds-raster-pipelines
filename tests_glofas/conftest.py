"""Fixtures for the GloFAS tests: the small GloFAS of tiny_glofas.py on local disk."""

import pytest
from tiny_glofas import TEST_VERSION, write_static

from src.glofas import mirror
from src.glofas.storage import LocalStorage


@pytest.fixture
def storage(tmp_path):
    return LocalStorage(tmp_path, TEST_VERSION.prefix)


@pytest.fixture
def ready(storage):
    """Storage with the static maps, the cell index and an empty store."""
    write_static(storage)
    mirror.cmd_static(storage, TEST_VERSION)
    mirror.cmd_init(storage, TEST_VERSION)
    return storage
