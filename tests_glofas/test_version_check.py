"""A year's file must be the GloFAS version that was asked for.

v4 and v5 have the same grid, cells, variable and stamps, so every other check
passes on a file of the wrong version, and EWDS has served one version under
the other's name. The only thing that tells them apart is the discharge itself,
so a file is compared with the other version's store before it is loaded.

Here two small versions, `va` and `vb`, each name the other.
"""

import dataclasses
import json

import numpy as np
import pytest
import zarr
from tiny_glofas import (
    AREA,
    LAND,
    TEST_VERSION,
    write_static,
    write_year_file,
    year_stamps,
    year_values,
)

from src.glofas import mirror
from src.glofas.storage import LocalStorage

VA = dataclasses.replace(
    TEST_VERSION, name="va", system_version="version_a", other="vb"
)
VB = dataclasses.replace(
    TEST_VERSION, name="vb", system_version="version_b", other="va"
)
PAIR = {"va": VA, "vb": VB}
REAL_VERSIONS = dict(mirror.VERSIONS)  # before the fixture below replaces them


@pytest.fixture(autouse=True)
def the_pair(monkeypatch):
    monkeypatch.setattr(mirror, "VERSIONS", PAIR)


def _ready(tmp_path, version):
    storage = LocalStorage(tmp_path, version.prefix)
    write_static(storage, version)
    mirror.cmd_static(storage, version)
    mirror.cmd_init(storage, version)
    return storage


def _put(storage, version, year, add=0.0, n_days=None):
    """The year's file in bronze. `add` shifts every value, as another model version would."""
    stamps = year_stamps(year, n_days=n_days)
    values = year_values(stamps) + add
    write_year_file(storage._path(version.bronze(year)), stamps, values=values)


@pytest.fixture
def a(tmp_path):
    return _ready(tmp_path, VA)


@pytest.fixture
def b(tmp_path):
    """The other version's store, with 2000 and 2001 loaded."""
    storage = _ready(tmp_path, VB)
    for year in (2000, 2001):
        _put(storage, VB, year)
    mirror.cmd_load(storage, VB, [2000, 2001], skip_version_check=True)
    return storage


def _nothing_written(storage, year):
    root = zarr.open_group(storage.zarr_store(read_only=True), mode="r")
    assert str(year) not in mirror.loaded_years(storage)
    assert not (root["q"][:] == root["q"][:]).any()  # every value still missing


def test_file_that_equals_the_other_version_is_refused(a, b):
    """The file asked for as va is the vb file, byte for byte. It must not be
    loaded: the store would then say va and hold vb."""
    _put(a, VA, 2001)  # the same values as vb's 2001
    with pytest.raises(ValueError, match="this file holds vb data, not va: at 10 of"):
        mirror.cmd_load(a, VA, [2001])
    _nothing_written(a, 2001)


def test_file_that_equals_the_other_version_at_one_cell_is_refused(a, b):
    """Two model versions do not give the same discharge at a large river for a
    whole year. One cell that does is enough to stop: a file that passed with a
    few cells equal would be a mix nobody can explain later."""
    stamps = year_stamps(2001)
    values = year_values(stamps) + 1.0
    biggest = np.unravel_index(np.nanargmax(AREA), AREA.shape)
    values[(slice(None), *biggest)] -= 1.0  # this one cell as in vb
    write_year_file(a._path(VA.bronze(2001)), stamps, values=values)
    with pytest.raises(ValueError, match="at 1 of the"):
        mirror.cmd_load(a, VA, [2001])
    _nothing_written(a, 2001)


def test_file_that_differs_is_loaded_and_the_record_says_what_was_checked(a, b):
    _put(a, VA, 2001, add=1.0)
    a.write_bytes(
        "bronze/_jobs.json",
        json.dumps(
            {"2001": {"request_id": "req-9", "submitted": None, "attempts": 1}}
        ).encode(),
    )
    mirror.cmd_load(a, VA, [2001])
    record = mirror.loaded_years(a)["2001"]
    assert record["system_version"] == "version_a"
    assert record["request_id"] == "req-9"
    assert record["version_check"] == {
        "done": True,
        "against": "vb",
        "cells": min(mirror.VERSION_CHECK_CELLS, int(LAND.sum())),
        "days": len(year_stamps(2001)),
        "cells_equal": 0,
    }


def test_only_the_days_both_hold_are_compared(a, tmp_path):
    """The other store may hold a year short (v4's 2024 does). The days it lacks
    are missing there, not different, and must not make a wrong file pass."""
    b = _ready(tmp_path, VB)
    _put(b, VB, 2002, n_days=200)
    mirror.cmd_load(b, VB, [2002], short_year=2002, skip_version_check=True)
    _put(a, VA, 2002)  # the vb values again, for the whole year
    with pytest.raises(ValueError, match="on every one of 200 days"):
        mirror.cmd_load(a, VA, [2002])
    _nothing_written(a, 2002)


def test_no_other_store_is_an_error_unless_the_check_is_skipped(a):
    """Not being able to check is not the same as having checked. The first
    store built has nothing to compare with, and that has to be said out loud."""
    _put(a, VA, 2001)
    with pytest.raises(RuntimeError, match="there is no vb store"):
        mirror.cmd_load(a, VA, [2001])
    _nothing_written(a, 2001)

    mirror.cmd_load(a, VA, [2001], skip_version_check=True)
    assert mirror.loaded_years(a)["2001"]["version_check"] == {
        "done": False,
        "why": "skipped on request",
    }


def test_year_the_other_store_lacks_is_an_error_unless_skipped(a, b):
    _put(a, VA, 2002, add=1.0)
    with pytest.raises(RuntimeError, match="the vb store does not hold 2002"):
        mirror.cmd_load(a, VA, [2002])
    _nothing_written(a, 2002)
    mirror.cmd_load(a, VA, [2002], skip_version_check=True)
    assert mirror.loaded_years(a)["2002"]["version_check"]["done"] is False


def test_wrong_version_on_a_refresh_keeps_the_old_record(a, b):
    """A refresh that brings back the other version's file must leave the year
    as it was, old record included."""
    _put(a, VA, 2001, add=1.0, n_days=200)
    mirror.cmd_load(a, VA, [2001], short_year=2001)
    before = mirror.loaded_years(a)["2001"]
    _put(a, VA, 2001)  # the refreshed file is vb's
    with pytest.raises(ValueError, match="this file holds vb data"):
        mirror.cmd_load(a, VA, [2001], replace=[2001])
    assert mirror.loaded_years(a)["2001"] == before


def test_version_with_no_other_is_loaded_and_says_so(ready):
    """The single test version names no other: there is nothing it could be
    mistaken for, and the record says the comparison was not made."""
    stamps = year_stamps(2001)
    write_year_file(ready._path(TEST_VERSION.bronze(2001)), stamps)
    mirror.cmd_load(ready, TEST_VERSION, [2001])
    assert mirror.loaded_years(ready)["2001"]["version_check"]["done"] is False


def test_v4_and_v5_name_each_other():
    """The real pair. A new version added without `other` would load unchecked."""
    assert REAL_VERSIONS["v4"].other == "v5" and REAL_VERSIONS["v5"].other == "v4"


def test_skipping_the_check_has_to_be_asked_for():
    parse = mirror._parser().parse_args
    for cmd in ("run", "load"):
        args = [cmd, "--version", "va", "--start-year", "2000", "--end-year", "2001"]
        assert parse(args).skip_version_check is False
        assert parse(args + ["--skip-version-check", "true"]).skip_version_check is True
