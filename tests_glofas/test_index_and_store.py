"""The cell index, the empty store, and what readers of the store rely on."""

import json

import numpy as np
import pandas as pd
import pytest
import zarr
from tiny_glofas import AREA, LAT, LDD, LON, TEST_VERSION, put_bronze, write_static

from src.glofas import mirror
from src.glofas.ewds import reanalysis_request
from src.glofas.storage import LocalStorage


# ---------------------------------------------------------------- versions and requests
@pytest.mark.parametrize("name, value", [("v4", "version_4_0"), ("v5", "version_5_0")])
def test_request_asks_for_the_version_given(name, value):
    """A year of the wrong version costs a request and gives plausible numbers,
    so the request must carry the version it was asked for and nothing else."""
    request = reanalysis_request(mirror.VERSIONS[name].system_version, 2024)
    assert request["system_version"] == value
    assert request["year"] == ["2024"]
    assert len(request["month"]) == 12 and len(request["day"]) == 31
    assert request["product_type"] == "consolidated"
    assert "area" not in request  # the whole globe


def test_versions_do_not_share_a_folder_or_a_file_name():
    v4, v5 = mirror.VERSIONS["v4"], mirror.VERSIONS["v5"]
    assert v4.prefix == "glofas/v4/reanalysis"
    assert v5.prefix == "glofas/v5/reanalysis"
    assert v4.bronze(2000) == "bronze/glofas_v4_consolidated_2000.nc"
    assert v5.bronze(2000) == "bronze/glofas_v5_consolidated_2000.nc"


def test_v4_axis_is_the_one_the_existing_store_was_built_with():
    """The v4 store is on the blob with 17,167 days from 2 January 1979. `init`
    refuses a store of another shape, so a changed date here would stop v4 loads."""
    v4 = mirror.VERSIONS["v4"]
    assert v4.time_start == pd.Timestamp("1979-01-02")
    assert len(pd.date_range(v4.time_start, v4.time_end, freq="D")) == 17_167
    assert (v4.first_year, v4.last_year) == (1979, 2025)


def test_years_outside_the_axis_are_refused():
    v5 = mirror.VERSIONS["v5"]
    mirror.check_years(v5, [1980, 2030])
    with pytest.raises(ValueError, match=r"\[1979\]"):
        mirror.check_years(v5, [1979, 1980])  # v5 starts in 1980
    with pytest.raises(ValueError, match=r"\[2031\]"):
        mirror.check_years(v5, [2031])


# ---------------------------------------------------------------- the cell index
def test_cells_are_land_cells_in_row_major_order():
    idx = mirror.build_cell_index(AREA, LDD, LAT, LON)
    assert len(idx) == 10
    assert idx.cell.tolist() == list(range(10))
    assert list(zip(idx.row, idx.col))[:5] == [(0, 1), (0, 2), (1, 1), (1, 2), (1, 3)]
    assert np.allclose(idx.lat, LAT[idx.row]) and np.allclose(idx.lon, LON[idx.col])
    # m2 in the file, km2 in the index
    assert idx.uparea_km2[0] == pytest.approx(AREA[0, 1] / 1e6)


def test_downstream_cell_follows_the_drain_direction():
    """South, east, west and north each resolve to the right neighbour, and a pit
    has none. A wrong sign here would send every river uphill."""
    idx = mirror.build_cell_index(AREA, LDD, LAT, LON)
    assert idx.downstream_cell.tolist() == [2, 3, 3, -1, 3, 6, 7, 8, -1, 8]


def test_downstream_cell_on_a_grid_stored_south_to_north():
    """The direction codes are geographic. If the latitude axis runs the other
    way, 'south' must move the other way through the rows."""
    idx = mirror.build_cell_index(AREA[::-1], LDD[::-1], LAT[::-1], LON)
    north_up = mirror.build_cell_index(AREA, LDD, LAT, LON)
    here = {(r.lat, r.lon): r for r in idx.itertuples()}
    for r in north_up.itertuples():
        mine = here[(r.lat, r.lon)]
        if r.downstream_cell == -1:
            assert mine.downstream_cell == -1
        else:
            want = north_up.iloc[r.downstream_cell]
            got = idx.iloc[mine.downstream_cell]
            assert (got.lat, got.lon) == (want.lat, want.lon)


def test_diagonal_flow_and_flow_off_the_grid():
    ldd = np.array([[3, 0], [0, 7]], dtype="int16")  # 3 = south-east, 7 = north-west
    area = np.where(ldd > 0, 1e6, np.nan)
    idx = mirror.build_cell_index(area, ldd, np.array([1.0, 0.0]), np.array([0.0, 1.0]))
    assert idx.downstream_cell.tolist() == [1, 0]
    off = np.array(
        [[8, 0], [0, 6]], dtype="int16"
    )  # north off the top, east off the side
    idx = mirror.build_cell_index(area, off, np.array([1.0, 0.0]), np.array([0.0, 1.0]))
    assert idx.downstream_cell.tolist() == [-1, -1]


def test_index_refuses_static_maps_that_disagree():
    ldd = LDD.copy()
    ldd[0, 1] = 0  # sea in one map, land in the other
    with pytest.raises(ValueError, match="land mask differs"):
        mirror.build_cell_index(AREA, ldd, LAT, LON)
    ldd = LDD.copy()
    ldd[0, 1] = 12  # not a drain-direction code
    with pytest.raises(ValueError, match="unknown drain-direction codes"):
        mirror.build_cell_index(AREA, ldd, LAT, LON)


def test_static_refuses_a_grid_of_another_shape(storage):
    """The real version expects 3000 x 7200. A static map of any other shape means
    ECMWF changed the grid, and every cell number would mean something else."""
    write_static(storage)
    with pytest.raises(ValueError, match="unexpected upstream-area grid"):
        mirror.cmd_static(storage, mirror.VERSIONS["v5"])
    assert storage.size("cells.parquet") is None


def test_static_does_not_rebuild_an_existing_index(storage):
    write_static(storage)
    storage.write_bytes("cells.parquet", b"an index a store was built on")
    mirror.cmd_static(storage, TEST_VERSION)
    assert storage.read_bytes("cells.parquet") == b"an index a store was built on"


# ---------------------------------------------------------------- the empty store
def _tiny_index(storage):
    idx = mirror.build_cell_index(AREA, LDD, LAT, LON)
    storage._path("").mkdir(parents=True, exist_ok=True)
    idx.to_parquet(storage._path("cells.parquet"), index=False)
    return idx


@pytest.mark.parametrize("name", ["v4", "v5"])
def test_store_is_what_the_stratus_reader_expects(tmp_path, name):
    """ocha-stratus reads this store (ocha_stratus.datasources.glofas). It finds the
    files by these paths, refuses any time unit but 'days since 1979-01-01', and
    cannot read a shard from Azure unless the shard index is at the start. v5
    starts in 1980 but must still count its days from 1979."""
    version = mirror.VERSIONS[name]
    storage = LocalStorage(tmp_path, version.prefix)
    idx = _tiny_index(storage)
    mirror.cmd_init(storage, version)

    assert storage.root == tmp_path / "global" / "glofas" / name / "reanalysis"
    assert (storage.root / "cells.parquet").is_file()
    assert (storage.root / "q.zarr" / "zarr.json").is_file()

    root = zarr.open_group(storage.zarr_store(read_only=True), mode="r")
    assert root["time"].attrs["units"] == "days since 1979-01-01"
    time = root["time"][:]
    axis = pd.Timestamp("1979-01-01") + pd.to_timedelta(time, unit="D")
    assert axis[0] == version.time_start and axis[-1] == version.time_end
    assert np.array_equal(np.diff(time), np.ones(len(time) - 1))

    q = root["q"]
    assert q.shape == (len(idx), len(time))
    assert q.dtype == "float32" and np.isnan(q.fill_value)
    assert q.shards == (4096, 1826) and q.chunks == (64, 1826)
    meta = json.loads((storage.root / "q.zarr" / "q" / "zarr.json").read_text())
    sharding = [c for c in meta["codecs"] if c["name"] == "sharding_indexed"]
    assert sharding[0]["configuration"]["index_location"] == "start"
    assert name in q.attrs["long_name"]
    assert version.system_version in q.attrs["source"]
    assert np.array_equal(root["lat"][:], idx.lat.values)


def test_cells_parquet_has_the_columns_readers_query(ready):
    cells = pd.read_parquet(ready._path("cells.parquet"))
    assert list(cells.columns) == [
        "cell",
        "row",
        "col",
        "lat",
        "lon",
        "uparea_km2",
        "downstream_cell",
        "ldd",
    ]


def test_init_leaves_an_existing_store_alone(ready):
    q = zarr.open_group(ready.zarr_store(), mode="r+")["q"]
    q[0, 0] = 42.0
    mirror.cmd_init(ready, TEST_VERSION)  # a second init must not wipe it
    assert zarr.open_group(ready.zarr_store(), mode="r")["q"][0, 0] == 42.0


def test_store_says_what_it_is(ready):
    """Someone who has only the Zarr store, not this repo, must be able to tell
    what it holds, where it came from, under what licence, and which arrays are
    the cells' coordinates."""
    root = zarr.open_group(ready.zarr_store(read_only=True), mode="r")
    assert root.attrs["glofas_version"] == TEST_VERSION.name
    assert TEST_VERSION.system_version in root.attrs["source"]
    assert root.attrs["license"] == "CEMS-FLOODS datasets licence"
    assert root["q"].attrs["units"] == "m3 s-1"
    assert root["q"].attrs["coordinates"] == "lat lon uparea_km2"
    assert root["lat"].attrs["units"] == "degrees_north"
    assert root["lon"].attrs["units"] == "degrees_east"
    assert root["uparea_km2"].attrs["units"] == "km2"
    # what the reader relies on is unchanged
    assert root["time"].attrs["units"] == "days since 1979-01-01"


def test_init_describes_an_older_store_without_touching_its_data(ready):
    """The v4 store was built before the description existed. A later init adds
    it, keeps the data and the list of loaded years, and a third init changes
    nothing."""
    put_bronze(ready, 2000)
    mirror.cmd_load(ready, TEST_VERSION, [2000])
    root = zarr.open_group(ready.zarr_store(), mode="r+")
    before = root["q"][:]
    for name in ("title", "license", "source"):
        del root.attrs[name]
    del root["lat"].attrs["units"]

    mirror.cmd_init(ready, TEST_VERSION)

    root = zarr.open_group(ready.zarr_store(read_only=True), mode="r")
    assert root.attrs["license"] == "CEMS-FLOODS datasets licence"
    assert root["lat"].attrs["units"] == "degrees_north"
    assert np.array_equal(root["q"][:], before, equal_nan=True)
    assert list(root["q"].attrs["years_loaded"]) == ["2000"]
    assert mirror.describe_store(root, TEST_VERSION) == []


def test_init_refuses_a_store_of_another_shape(ready):
    """A store built on another time axis or index is somebody's data, not a
    blank to initialise over."""
    longer = TEST_VERSION.__class__(
        **{**TEST_VERSION.__dict__, "time_end": pd.Timestamp("2004-01-01")}
    )
    with pytest.raises(RuntimeError, match="Refusing to touch it"):
        mirror.cmd_init(ready, longer)


def test_init_needs_the_index(storage):
    with pytest.raises(FileNotFoundError, match="run `static` first"):
        mirror.cmd_init(storage, TEST_VERSION)
