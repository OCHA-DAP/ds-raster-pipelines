"""A year that was loaded short: left alone, refreshed when asked, never built on.

The last year of the product ends before its 1 January stamp when it is loaded.
Until that year is complete, the year after it must not be loaded beside it:
the missing days would sit in the middle of the loaded period, where the
reader refuses to read.
"""

import json

import numpy as np
import pytest
import zarr
from test_run import FakeEwds, FakeResponse, NoEwds
from tiny_glofas import TEST_VERSION, put_bronze, write_year_file, year_stamps

from src.glofas import mirror


@pytest.fixture(autouse=True)
def downloads(monkeypatch):
    """Result links are local paths here; a 'download' reads the file. No sleeping."""
    monkeypatch.setattr(mirror.requests, "get", lambda href, **kw: FakeResponse(href))
    monkeypatch.setattr(mirror.time, "sleep", lambda s: None)


@pytest.fixture
def short_2001(ready):
    """2000 loaded whole, 2001 loaded with its first 200 days, as the product's last year."""
    put_bronze(ready, 2000)
    put_bronze(ready, 2001, stamps=year_stamps(2001, n_days=200))
    mirror.cmd_run(
        ready,
        TEST_VERSION,
        [2000, 2001],
        poll_s=0,
        allow_short_last=True,
        ewds=NoEwds(),
    )
    assert mirror.loaded_years(ready)["2001"]["complete"] is False
    return ready


def put_short(path, year, n_days):
    """A served file that stops after `n_days` days."""
    return write_year_file(path, year_stamps(year, n_days=n_days))


def _ledger(storage):
    return json.loads(storage.read_bytes("bronze/_jobs.json"))


def _days_loaded(storage, year):
    """How many of the year's days hold values in the store."""
    root = zarr.open_group(storage.zarr_store(read_only=True), mode="r")
    days = (year_stamps(year) - mirror.EPOCH).days.values - root["time"][0]
    return int(np.isfinite(root["q"][0, days]).sum())


def test_year_after_a_short_year_is_refused_before_any_request(short_2001):
    """v4 is in this state today: 2024 stops at 31 December, so loading 2025
    would leave 1 January 2025 missing between them. The run has to stop before
    it asks Copernicus for anything, and say what to do."""
    with pytest.raises(
        RuntimeError, match="--refresh-incomplete and --start-year 2001"
    ):
        mirror.cmd_run(short_2001, TEST_VERSION, [2002], poll_s=0, ewds=NoEwds())


def test_load_alone_refuses_the_year_after_a_short_year(short_2001):
    """`load` is the other way into the store, so it checks as well."""
    put_bronze(short_2001, 2002)
    with pytest.raises(RuntimeError, match="would leave days missing"):
        mirror.cmd_load(short_2001, TEST_VERSION, [2002])
    assert "2002" not in mirror.loaded_years(short_2001)


def test_short_year_is_left_alone_unless_a_refresh_is_asked_for(short_2001):
    """A rerun over the same years is the normal way to resume. It must not make
    a new request for the short year each time on a key the team shares."""
    before = mirror.loaded_years(short_2001)["2001"]
    mirror.cmd_run(
        short_2001,
        TEST_VERSION,
        [2000, 2001],
        poll_s=0,
        allow_short_last=True,
        ewds=NoEwds(),
    )
    assert mirror.loaded_years(short_2001)["2001"] == before


def test_refresh_requests_the_year_again_and_loads_the_next_one_after_it(
    short_2001, tmp_path, monkeypatch
):
    """The whole repair in one run: 2001 is requested again and completed, and
    only then is 2002 loaded, although its file was there first."""
    put_bronze(short_2001, 2002)
    # the three requests that built the short year must not block its refresh
    short_2001.write_bytes(
        "bronze/_jobs.json",
        json.dumps(
            {"2001": {"request_id": "old", "submitted": None, "attempts": 3}}
        ).encode(),
    )
    ewds = FakeEwds({2001: ["accepted"]}, tmp_path)
    polls = []
    real_job = ewds.job

    def job(request_id):
        polls.append(request_id)
        if len(polls) == 3:  # 2002 has been ready for two rounds by then
            ewds.status[request_id] = "successful"
        return real_job(request_id)

    ewds.job = job
    order = []
    real_load = mirror.load_year_file

    def load_year_file(nc_path, year, *args, **kwargs):
        order.append(year)
        return real_load(nc_path, year, *args, **kwargs)

    monkeypatch.setattr(mirror, "load_year_file", load_year_file)
    assert _days_loaded(short_2001, 2001) == 200

    mirror.cmd_run(
        short_2001,
        TEST_VERSION,
        [2001, 2002],
        poll_s=0,
        refresh_incomplete=True,
        ewds=ewds,
    )

    assert ewds.submitted == [(2001, "req-2001-1")]  # a new request, and only for 2001
    assert order == [2001, 2002]
    records = mirror.loaded_years(short_2001)
    assert records["2001"]["complete"] is True and records["2002"]["complete"] is True
    assert _days_loaded(short_2001, 2001) == len(year_stamps(2001))
    entry = _ledger(short_2001)["2001"]
    assert entry["request_id"] == "req-2001-1" and entry["attempts"] == 1


def test_refresh_that_is_refused_keeps_the_old_record(short_2001, tmp_path):
    """If the new file is no better (still short, and not the last year of this
    run), the load stops at its checks. The year must stay readable as it was:
    the old record is removed only once the new file is about to be written."""
    before = mirror.loaded_years(short_2001)["2001"]
    ewds = FakeEwds({2001: ["successful"]}, tmp_path)
    ewds.result_href = lambda request_id: str(
        put_short(tmp_path / "served.nc", 2001, 250)
    )
    with pytest.raises(ValueError, match="expected stamps 2001-01-02 .. 2002-01-01"):
        mirror.cmd_run(
            short_2001,
            TEST_VERSION,
            [2001],
            poll_s=0,
            refresh_incomplete=True,
            ewds=ewds,
        )
    assert mirror.loaded_years(short_2001)["2001"] == before


def test_refresh_of_a_year_that_is_still_short_is_recorded_as_short(
    short_2001, tmp_path
):
    """The product may have moved on without reaching the end of the year. With
    the short last year allowed, the new days are loaded and the record still
    says incomplete."""
    ewds = FakeEwds({2001: ["successful"]}, tmp_path)
    ewds.result_href = lambda request_id: str(
        put_short(tmp_path / "served.nc", 2001, 250)
    )
    mirror.cmd_run(
        short_2001,
        TEST_VERSION,
        [2001],
        poll_s=0,
        refresh_incomplete=True,
        allow_short_last=True,
        ewds=ewds,
    )
    record = mirror.loaded_years(short_2001)["2001"]
    assert record["complete"] is False and record["days"] == 250
    assert _days_loaded(short_2001, 2001) == 250


class Stopped(Exception):
    pass


def test_stopped_refresh_carries_on_with_its_own_request(
    short_2001, tmp_path, monkeypatch
):
    """A run that stops while the refresh request is queued must find that
    request again. It must not take the old short file for the new one, and
    must not make a second request."""
    ewds = FakeEwds({2001: ["accepted"]}, tmp_path)

    def stop(seconds):
        raise Stopped

    monkeypatch.setattr(mirror.time, "sleep", stop)
    with pytest.raises(Stopped):
        mirror.cmd_run(
            short_2001,
            TEST_VERSION,
            [2001],
            poll_s=0,
            refresh_incomplete=True,
            ewds=ewds,
        )
    assert mirror.loaded_years(short_2001)["2001"]["complete"] is False

    ewds.status["req-2001-1"] = "successful"
    mirror.cmd_run(
        short_2001, TEST_VERSION, [2001], poll_s=0, refresh_incomplete=True, ewds=ewds
    )
    assert ewds.submitted == [(2001, "req-2001-1")]
    assert mirror.loaded_years(short_2001)["2001"]["complete"] is True


def test_refresh_stopped_after_the_download_loads_without_a_request(
    short_2001, tmp_path, monkeypatch
):
    """The new file is in bronze and the run stops before loading it. The next
    run loads that file: the ledger says it belongs to this refresh."""
    ewds = FakeEwds({2001: ["successful"]}, tmp_path)

    def stop(*args, **kwargs):
        raise Stopped

    monkeypatch.setattr(mirror, "cmd_load", stop)
    with pytest.raises(Stopped):
        mirror.cmd_run(
            short_2001,
            TEST_VERSION,
            [2001],
            poll_s=0,
            refresh_incomplete=True,
            ewds=ewds,
        )
    monkeypatch.undo()
    mirror.cmd_run(
        short_2001,
        TEST_VERSION,
        [2001],
        poll_s=0,
        refresh_incomplete=True,
        ewds=NoEwds(),
    )
    assert mirror.loaded_years(short_2001)["2001"]["complete"] is True


def test_href_cannot_be_used_for_a_refresh(short_2001):
    with pytest.raises(ValueError, match="a refresh needs a new request"):
        mirror.cmd_run(
            short_2001,
            TEST_VERSION,
            [2001],
            href="unused",
            refresh_incomplete=True,
            ewds=NoEwds(),
        )
