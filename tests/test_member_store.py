import numpy as np
import pytest
import xarray as xr
import zarr

from src.utils.member_store import MemberStore

Y = np.array([0.4, 0.0, -0.4, -0.8, -1.2])
X = np.array([10.0, 10.4, 10.8, 11.2, 11.6, 12.0])
ATTRS = {"units": "K"}


def make_store(tmp_path, **overrides):
    settings = {
        "mode": "local",
        "container_name": "raster",
        "path": "members.zarr",
        "local_base_dir": tmp_path,
        "issued_start": "2020-01-01",
        "issued_end": "2020-12-01",
        "n_members": 5,
        "n_leadtimes": 7,
    }
    settings.update(overrides)
    return MemberStore(**settings)


def issue_data(n_leadtimes, n_members, seed=0):
    rng = np.random.default_rng(seed)
    members = rng.normal(280, 5, (n_leadtimes, n_members, Y.size, X.size))
    members = members.astype("float32")
    return members, members.mean(axis=1)


def read(store):
    # chunks=None: read without dask, as the pipeline's environment has none
    return xr.open_dataset(store.local_root, engine="zarr", chunks=None)


def files(store):
    return {
        str(p.relative_to(store.local_root)): p.read_bytes()
        for p in store.local_root.rglob("*")
        if p.is_file()
    }


def test_issue_reads_back_exactly_with_xarray(tmp_path):
    store = make_store(tmp_path)
    members, mean = issue_data(7, 5)
    store.write_issue("t2m", ATTRS, "2020-03-01", range(7), members, mean, Y, X)

    ds = read(store)
    assert ds.t2m.dims == ("issued", "leadtime", "member", "y", "x")
    assert ds.t2m.attrs["units"] == "K"
    np.testing.assert_array_equal(ds.t2m.sel(issued="2020-03-01").values, members)
    np.testing.assert_array_equal(ds.t2m_mean.sel(issued="2020-03-01").values, mean)
    assert ds.t2m_n_members.dtype == np.int16
    assert ds.t2m_n_members.sel(issued="2020-03-01").values.tolist() == [5] * 7
    np.testing.assert_array_equal(ds.y.values, Y)
    np.testing.assert_array_equal(ds.x.values, X)


def test_fewer_members_than_slots_pads_with_nan_and_records_the_count(tmp_path):
    # Hindcast years have 25 members in a store laid out for 51
    store = make_store(tmp_path)
    members, mean = issue_data(7, 3)
    store.write_issue("t2m", ATTRS, "2020-03-01", range(7), members, mean, Y, X)

    issue = read(store).sel(issued="2020-03-01")
    np.testing.assert_array_equal(issue.t2m.values[:, :3], members)
    assert np.isnan(issue.t2m.values[:, 3:]).all()
    assert issue.t2m_n_members.values.tolist() == [3] * 7


def test_never_written_issue_is_zero_in_the_record_and_stores_nothing(tmp_path):
    store = make_store(tmp_path)
    members, mean = issue_data(7, 5)
    store.write_issue("t2m", ATTRS, "2020-03-01", range(7), members, mean, Y, X)

    ds = read(store)
    # 0, not NaN: "not written" must be a value a reader can test for
    assert ds.t2m_n_members.sel(issued="2020-04-01").values.tolist() == [0] * 7
    assert np.isnan(ds.t2m.sel(issued="2020-04-01").values).all()
    # The 5 x 6 test grid is cut into 3 x 3 tiles of 2 x 2 cells: 7 lead times x 9
    # tiles for the one written issue, and nothing for the other 11 issues
    chunks = [p for p in (store.local_root / "t2m").iterdir() if p.name[0] != "."]
    assert len(chunks) == 7 * 9


def test_later_lead_times_top_up_an_issue_without_touching_earlier_ones(tmp_path):
    # MARS releases the forecast months of a recent issue one at a time
    store = make_store(tmp_path)
    members, mean = issue_data(7, 5)
    store.write_issue(
        "t2m", ATTRS, "2020-03-01", [0, 1, 2], members[:3], mean[:3], Y, X
    )
    assert read(store).t2m_n_members.sel(issued="2020-03-01").values.tolist() == [
        5,
        5,
        5,
        0,
        0,
        0,
        0,
    ]
    before = files(store)

    store.write_issue(
        "t2m", ATTRS, "2020-03-01", [3, 4, 5, 6], members[3:], mean[3:], Y, X
    )
    after = files(store)
    issue = read(store).sel(issued="2020-03-01")
    np.testing.assert_array_equal(issue.t2m.values, members)
    assert issue.t2m_n_members.values.tolist() == [5] * 7
    unchanged = [k for k in before if k.startswith("t2m/") or k.startswith("t2m_mean/")]
    assert all(before[k] == after[k] for k in unchanged)


def test_rewriting_an_issue_leaves_the_store_byte_identical(tmp_path):
    store = make_store(tmp_path)
    members, mean = issue_data(7, 5)
    store.write_issue("t2m", ATTRS, "2020-03-01", range(7), members, mean, Y, X)
    before = files(store)
    store.write_issue("t2m", ATTRS, "2020-03-01", range(7), members, mean, Y, X)
    assert files(store) == before


def test_rewriting_with_fewer_members_leaves_no_stale_members(tmp_path):
    store = make_store(tmp_path)
    members, mean = issue_data(7, 5)
    store.write_issue("t2m", ATTRS, "2020-03-01", range(7), members, mean, Y, X)
    fewer, fewer_mean = issue_data(7, 3, seed=1)
    store.write_issue("t2m", ATTRS, "2020-03-01", range(7), fewer, fewer_mean, Y, X)

    issue = read(store).sel(issued="2020-03-01")
    np.testing.assert_array_equal(issue.t2m.values[:, :3], fewer)
    assert np.isnan(issue.t2m.values[:, 3:]).all()
    assert issue.t2m_n_members.values.tolist() == [3] * 7


def test_failed_write_is_not_marked_as_written(tmp_path):
    store = make_store(tmp_path)
    members, mean = issue_data(7, 5)
    store.write_issue("t2m", ATTRS, "2020-02-01", range(7), members, mean, Y, X)

    # A crash after the members are written and before the record is: write the
    # members of a second issue directly, as write_issue does in its first step
    group = zarr.open_group(str(store.local_root), mode="r+")
    group["t2m"][2, :, :5] = members
    ds = read(store)
    assert np.isfinite(ds.t2m.sel(issued="2020-03-01").values).any()
    assert ds.t2m_n_members.sel(issued="2020-03-01").values.tolist() == [0] * 7


def test_second_variable_is_added_to_an_existing_store(tmp_path):
    store = make_store(tmp_path)
    members, mean = issue_data(7, 5)
    store.write_issue("t2m", ATTRS, "2020-03-01", range(7), members, mean, Y, X)
    store.write_issue(
        "tprate", {"units": "m s-1"}, "2020-03-01", range(7), members, mean, Y, X
    )
    ds = read(store)
    assert {"t2m", "t2m_mean", "t2m_n_members", "tprate", "tprate_mean"} <= set(ds)
    assert ds.tprate.attrs["units"] == "m s-1"
    np.testing.assert_array_equal(ds.t2m.sel(issued="2020-03-01").values, members)


def test_store_built_for_another_grid_is_refused(tmp_path):
    store = make_store(tmp_path)
    members, mean = issue_data(7, 5)
    store.write_issue("t2m", ATTRS, "2020-03-01", range(7), members, mean, Y, X)
    before = files(store)
    with pytest.raises(ValueError, match="different 'x' coordinate"):
        store.write_issue(
            "t2m", ATTRS, "2020-04-01", range(7), members, mean, Y, X + 0.4
        )
    assert files(store) == before


def test_store_built_for_another_member_count_is_refused(tmp_path):
    members, mean = issue_data(7, 5)
    make_store(tmp_path).write_issue(
        "t2m", ATTRS, "2020-03-01", range(7), members, mean, Y, X
    )
    with pytest.raises(ValueError, match="different 'member' coordinate"):
        make_store(tmp_path, n_members=9).write_issue(
            "t2m", ATTRS, "2020-04-01", range(7), members, mean, Y, X
        )


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"issued": "2021-01-01"}, "outside the member store's range"),
        ({"leadtimes": [0, 2, 3, 4, 5, 6, 7]}, "not a consecutive run"),
        ({"leadtimes": range(1, 8)}, "not a consecutive run"),
        ({"n_written": 6}, "the store holds 1 to 5"),
        ({"dtype": "float64"}, "Expected float32"),
    ],
)
def test_bad_input_raises_before_anything_is_written(tmp_path, kwargs, message):
    store = make_store(tmp_path)
    members, mean = issue_data(7, kwargs.get("n_written", 5))
    dtype = kwargs.get("dtype", "float32")
    with pytest.raises(ValueError, match=message):
        store.write_issue(
            "t2m",
            ATTRS,
            kwargs.get("issued", "2020-03-01"),
            kwargs.get("leadtimes", range(7)),
            members.astype(dtype),
            mean.astype(dtype),
            Y,
            X,
        )
    assert not store.local_root.exists()
