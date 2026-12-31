"""Loading a year's file into the store: what gets written, and what is refused."""

import json

import numpy as np
import pandas as pd
import pytest
import zarr
from tiny_glofas import (
    LAND,
    LAT,
    TEST_VERSION,
    put_bronze,
    write_year_file,
    year_stamps,
    year_values,
)

from src.glofas import mirror


def _q(storage):
    return zarr.open_group(storage.zarr_store(read_only=True), mode="r")["q"]


def _columns(year):
    """Where a full year sits on the test store's time axis (it starts 2000-01-02)."""
    start = (pd.Timestamp(year, 1, 2) - TEST_VERSION.time_start).days
    return slice(start, start + len(year_stamps(year)))


# ---------------------------------------------------------------- time stamps
def test_a_full_year_runs_2_january_to_1_january():
    assert mirror.check_stamps(year_stamps(2001), 2001, may_end_early=False) is True
    assert len(year_stamps(2000)) == 366  # a leap year is one stamp longer
    assert mirror.check_stamps(year_stamps(2000), 2000, may_end_early=False) is True


def test_stamps_shifted_by_a_day_are_refused():
    """Some copies of GloFAS shift the stamps back a day. If EWDS ever served a
    file stamped 1 January to 31 December, every value would land one day off."""
    shifted = year_stamps(2001) - pd.Timedelta(days=1)
    with pytest.raises(ValueError, match="expected stamps 2001-01-02"):
        mirror.check_stamps(shifted, 2001, may_end_early=False)
    with pytest.raises(ValueError, match="expected stamps 2001-01-02"):
        mirror.check_stamps(shifted, 2001, may_end_early=True)


def test_a_file_of_another_year_is_refused():
    with pytest.raises(ValueError, match="expected stamps 2002-01-02"):
        mirror.check_stamps(year_stamps(2001), 2002, may_end_early=True)


def test_a_gap_in_the_days_is_refused():
    stamps = year_stamps(2001).delete(100)
    with pytest.raises(ValueError, match="not consecutive"):
        mirror.check_stamps(stamps, 2001, may_end_early=True)


def test_a_year_that_stops_early_needs_to_be_asked_for():
    """The product's last year ends before 1 January. That is accepted only on
    request, and reported as incomplete; by default a truncated file is an error
    and the message says which option accepts it."""
    short = year_stamps(2001, n_days=300)
    with pytest.raises(ValueError, match="--allow-short-last-year"):
        mirror.check_stamps(short, 2001, may_end_early=False)
    assert mirror.check_stamps(short, 2001, may_end_early=True) is False


# ---------------------------------------------------------------- loading
def test_load_writes_the_year_and_nothing_else(ready):
    stamps = put_bronze(ready, 2001)
    mirror.cmd_load(ready, TEST_VERSION, [2001])

    q = _q(ready)[:]
    expected = year_values(stamps).transpose(1, 2, 0)[LAND]  # (cells, days)
    assert np.array_equal(q[:, _columns(2001)], expected)
    # the years on either side are still empty, so "not loaded" reads as NaN
    assert np.isnan(q[:, _columns(2000)]).all() and np.isnan(q[:, _columns(2002)]).all()


def test_load_record_has_what_readers_and_reruns_need(ready):
    """ocha-stratus reads `first`, `last`, `days` and `complete` from the record to
    know which days hold data. `run` reads its existence to skip the year."""
    put_bronze(ready, 2000)
    mirror.cmd_load(ready, TEST_VERSION, [2000])
    record = json.loads(ready.read_bytes("q.zarr/_loaded/2000.json"))
    assert record["first"] == "2000-01-02" and record["last"] == "2001-01-01"
    assert record["days"] == 366 and record["complete"] is True
    assert record["nan_on_land"] == 0 and record["finite_off_land"] == 0
    assert _q(ready).attrs["years_loaded"]["2000"]["days"] == 366


def test_a_loaded_year_is_not_loaded_again(ready):
    put_bronze(ready, 2001)
    mirror.cmd_load(ready, TEST_VERSION, [2001])
    before = ready.read_bytes("q.zarr/_loaded/2001.json")
    ready._path(
        TEST_VERSION.bronze(2001)
    ).unlink()  # a second load could not even read it
    mirror.cmd_load(ready, TEST_VERSION, [2001])
    assert ready.read_bytes("q.zarr/_loaded/2001.json") == before


def test_bands_give_the_same_store_as_one_read(ready):
    """The real load goes through the grid 231 rows at a time. Cut into bands of
    two rows, including one with no land, the result must be identical."""
    stamps = put_bronze(ready, 2001)
    root = zarr.open_group(ready.zarr_store(), mode="r+")
    mirror.load_year_file(
        ready._path(TEST_VERSION.bronze(2001)),
        2001,
        root["q"],
        root["time"][:],
        mirror.load_index(ready),
        grid_shape=TEST_VERSION.grid_shape,
        band_rows=2,
    )
    expected = year_values(stamps).transpose(1, 2, 0)[LAND]
    assert np.array_equal(root["q"][:, _columns(2001)], expected)


def test_short_last_year_is_loaded_and_marked_incomplete(ready):
    put_bronze(ready, 2002, stamps=year_stamps(2002, n_days=300))
    with pytest.raises(ValueError, match="--allow-short-last-year"):
        mirror.cmd_load(ready, TEST_VERSION, [2002])
    assert ready.size("q.zarr/_loaded/2002.json") is None

    mirror.cmd_load(ready, TEST_VERSION, [2002], short_year=2002)
    record = json.loads(ready.read_bytes("q.zarr/_loaded/2002.json"))
    assert record["complete"] is False and record["days"] == 300
    q = _q(ready)[:, _columns(2002)]
    assert np.isfinite(q[:, :300]).all() and np.isnan(q[:, 300:]).all()


# ---------------------------------------------------------------- refusals
def _assert_nothing_loaded(storage, year):
    assert storage.size(f"q.zarr/_loaded/{year}.json") is None
    assert np.isnan(_q(storage)[:]).all()


def test_missing_value_on_land_is_refused(ready):
    """A NaN on a land cell would be stored as 'no discharge that day' and read
    back as a gap nobody can tell from a missing year."""
    stamps = year_stamps(2001)
    values = year_values(stamps)
    values[17, 0, 1] = np.nan
    put_bronze(ready, 2001, values=values)
    with pytest.raises(ValueError, match="NaN on land 1, finite off land 0"):
        mirror.cmd_load(ready, TEST_VERSION, [2001])
    _assert_nothing_loaded(ready, 2001)


def test_value_on_sea_is_refused(ready):
    """A value where the index has no cell means the file's land mask is not the
    index's: the file is another grid or another version."""
    stamps = year_stamps(2001)
    values = year_values(stamps)
    values[:, 0, 0] = 1.0
    put_bronze(ready, 2001, values=values)
    with pytest.raises(ValueError, match="finite off land 365"):
        mirror.cmd_load(ready, TEST_VERSION, [2001])
    _assert_nothing_loaded(ready, 2001)


def test_file_stored_south_to_north_is_refused(ready):
    """Same values, latitude axis reversed: without the coordinate check every
    row would be written to the cell on the other side of the equator."""
    stamps = year_stamps(2001)
    write_year_file(
        ready._path(TEST_VERSION.bronze(2001)),
        stamps,
        values=year_values(stamps)[:, ::-1, :],
        lat=LAT[::-1],
    )
    with pytest.raises(ValueError, match="coordinates differ"):
        mirror.cmd_load(ready, TEST_VERSION, [2001])
    _assert_nothing_loaded(ready, 2001)


def test_wrong_year_in_the_file_is_refused(ready):
    put_bronze(ready, 2001, stamps=year_stamps(2002))  # 2002's days under 2001's name
    with pytest.raises(ValueError, match="expected stamps 2001-01-02"):
        mirror.cmd_load(ready, TEST_VERSION, [2001])
    _assert_nothing_loaded(ready, 2001)


def test_year_with_no_file_in_bronze_is_an_error(ready):
    with pytest.raises(FileNotFoundError):
        mirror.cmd_load(ready, TEST_VERSION, [2001])


def test_year_outside_the_axis_is_refused_before_reading(ready):
    with pytest.raises(ValueError, match="outside the store's time axis"):
        mirror.cmd_load(ready, TEST_VERSION, [1999])
