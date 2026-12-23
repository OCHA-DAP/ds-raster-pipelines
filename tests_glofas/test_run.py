"""The resumable run: when it asks EWDS for a year, and when it must not.

EWDS is replaced by a scripted stand-in. Every request made there holds a place
in the queue of a key the whole team shares, so these tests count requests.
"""

import json

import pytest
import requests
from tiny_glofas import TEST_VERSION, put_bronze, write_year_file, year_stamps

from src.glofas import mirror


class FakeEwds:
    """EWDS with a script: per year, the statuses its requests go through.

    `script[year]` is a list with one entry per request made for that year. Each
    entry is the status that request reports when polled.
    """

    def __init__(self, script, tmp_path, invisible=()):
        self.script = {y: list(s) for y, s in script.items()}
        self.tmp_path = tmp_path
        self.invisible = set(invisible)
        self.submitted, self.dismissed = [], []
        self.status = {}
        self.collected = set()
        self.most_at_once = 0

    def _at_ewds(self):
        """Requests that are queued, running, or done but not yet downloaded."""
        return [
            r
            for r, status in self.status.items()
            if status in ("accepted", "running")
            or (status == "successful" and r not in self.collected)
        ]

    def submit(self, request):
        year = int(request["year"][0])
        request_id = f"req-{year}-{sum(y == year for y, _ in self.submitted) + 1}"
        self.submitted.append((year, request_id))
        self.status[request_id] = self.script[year].pop(0)
        self.most_at_once = max(self.most_at_once, len(self._at_ewds()))
        return request_id

    def job(self, request_id):
        if request_id in self.invisible:
            return None
        return {"status": self.status[request_id], "metadata": "why it ended"}

    def result_href(self, request_id):
        assert self.status[request_id] == "successful"
        self.collected.add(request_id)
        year = int(request_id.split("-")[1])
        path = self.tmp_path / f"served_{request_id}.nc"
        write_year_file(path, year_stamps(year))
        return str(path)

    def dismiss(self, request_id):
        self.dismissed.append(request_id)
        self.status[request_id] = "dismissed"


class NoEwds:
    """Stands for EWDS in runs that must not touch it at all."""

    def __getattr__(self, name):
        raise AssertionError(f"EWDS was used ({name}) in a run that needed no request")


class FakeResponse:
    def __init__(self, path):
        self.data = open(path, "rb").read()
        self.headers = {"Content-Length": str(len(self.data))}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size):
        for i in range(0, len(self.data), chunk_size):
            yield self.data[i : i + chunk_size]


@pytest.fixture(autouse=True)
def downloads(monkeypatch):
    """Result links are local paths here; a 'download' reads the file. No sleeping."""
    monkeypatch.setattr(mirror.requests, "get", lambda href, **kw: FakeResponse(href))
    monkeypatch.setattr(mirror.time, "sleep", lambda s: None)


def _ledger(storage):
    return json.loads(storage.read_bytes("bronze/_jobs.json"))


def _loaded(storage):
    return sorted(mirror.loaded_years(storage))


def test_run_requests_streams_loads_and_records(ready, tmp_path):
    ewds = FakeEwds({2000: ["successful"], 2001: ["successful"]}, tmp_path)
    mirror.cmd_run(ready, TEST_VERSION, [2000, 2001], poll_s=0, ewds=ewds)

    assert [y for y, _ in ewds.submitted] == [
        2000,
        2001,
    ]  # one request per year, in order
    assert _loaded(ready) == ["2000", "2001"]
    assert ready.size(TEST_VERSION.bronze(2000)) > 0
    ledger = _ledger(ready)
    assert (
        ledger["2000"]["request_id"] == "req-2000-1" and ledger["2000"]["attempts"] == 1
    )


@pytest.mark.parametrize("max_queued", [1, 2])
def test_run_keeps_only_a_few_requests_at_ewds(ready, tmp_path, max_queued):
    """EWDS runs one request per key at a time and the key is shared. Asking for
    every year up front would put the whole backfill ahead of everyone else's
    requests, so only `max_queued` are ever waiting there."""
    ewds = FakeEwds({y: ["successful"] for y in (2000, 2001, 2002)}, tmp_path)
    mirror.cmd_run(
        ready,
        TEST_VERSION,
        [2000, 2001, 2002],
        poll_s=0,
        max_queued=max_queued,
        ewds=ewds,
    )
    assert ewds.most_at_once == max_queued
    assert _loaded(ready) == ["2000", "2001", "2002"]


def test_rerun_of_a_finished_run_asks_ewds_for_nothing(ready, tmp_path):
    ewds = FakeEwds({2000: ["successful"]}, tmp_path)
    mirror.cmd_run(ready, TEST_VERSION, [2000], poll_s=0, ewds=ewds)
    mirror.cmd_run(ready, TEST_VERSION, [2000], poll_s=0, ewds=NoEwds())


def test_year_already_in_bronze_is_loaded_without_a_request(ready):
    """The run was stopped between the download and the load. Starting it again
    must pick up the file, not queue the year a second time."""
    put_bronze(ready, 2001)
    mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds=NoEwds())
    assert _loaded(ready) == ["2001"]


def test_rerun_polls_the_request_in_the_ledger(ready, tmp_path):
    """The run was stopped while EWDS was still working. The request id is in the
    ledger, so the next run waits for that request and makes no new one."""
    ewds = FakeEwds({2001: ["successful"]}, tmp_path)
    ewds.status["req-earlier"] = "successful"
    ewds.result_href = lambda request_id: str(
        write_year_file(tmp_path / "earlier.nc", year_stamps(2001))
    )
    ready.write_bytes(
        "bronze/_jobs.json",
        json.dumps(
            {"2001": {"request_id": "req-earlier", "submitted": None, "attempts": 1}}
        ).encode(),
    )
    mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds=ewds)
    assert ewds.submitted == []
    assert _loaded(ready) == ["2001"]


def test_failed_request_is_made_again_and_counted(ready, tmp_path):
    ewds = FakeEwds({2001: ["failed", "successful"]}, tmp_path)
    mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds=ewds)
    assert [r for _, r in ewds.submitted] == ["req-2001-1", "req-2001-2"]
    assert _ledger(ready)["2001"]["attempts"] == 2
    assert _loaded(ready) == ["2001"]


def test_run_stops_after_three_requests_for_one_year(ready, tmp_path):
    """A year that keeps failing must not be queued for ever on a shared key.
    The count is in the ledger, so starting the run again does not reset it."""
    ewds = FakeEwds({2001: ["failed"] * 5}, tmp_path)
    with pytest.raises(RuntimeError, match="3 requests have already been made"):
        mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds=ewds)
    assert len(ewds.submitted) == 3

    with pytest.raises(RuntimeError, match="3 requests have already been made"):
        mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds=ewds)
    assert len(ewds.submitted) == 3
    assert _loaded(ready) == []


def test_request_this_key_cannot_see_is_made_again_within_the_limit(ready, tmp_path):
    """The ledger can hold an id made with another key. It is asked for again
    with this key, and that counts towards the limit like any other request."""
    ewds = FakeEwds({2001: ["successful"]}, tmp_path, invisible={"other-key-id"})
    ready.write_bytes(
        "bronze/_jobs.json",
        json.dumps(
            {"2001": {"request_id": "other-key-id", "submitted": None, "attempts": 2}}
        ).encode(),
    )
    mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds=ewds)
    assert _ledger(ready)["2001"] == {
        "request_id": "req-2001-1",
        "submitted": _ledger(ready)["2001"]["submitted"],
        "attempts": 3,
    }

    ready._path("q.zarr/_loaded/2001.json").unlink()
    ready._path(TEST_VERSION.bronze(2001)).unlink()
    ewds.invisible.add("req-2001-1")
    with pytest.raises(RuntimeError, match="not visible to this key"):
        mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds=ewds)


def test_stuck_request_is_dismissed_before_it_is_made_again(ready, tmp_path):
    """A request older than the timeout is taken out of the EWDS queue first.
    Left there it would still run, for nobody, ahead of everything else on the key."""
    ewds = FakeEwds({2001: ["successful"]}, tmp_path)
    ewds.status["req-stuck"] = "accepted"
    ready.write_bytes(
        "bronze/_jobs.json",
        json.dumps(
            {
                "2001": {
                    "request_id": "req-stuck",
                    "submitted": "2000-01-01T00:00:00+00:00",
                    "attempts": 1,
                }
            }
        ).encode(),
    )
    mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds_timeout_h=6, ewds=ewds)
    assert ewds.dismissed == ["req-stuck"]
    assert [r for _, r in ewds.submitted] == ["req-2001-1"]
    assert _loaded(ready) == ["2001"]


def test_only_the_last_year_of_a_run_may_end_early(ready, tmp_path):
    """With --allow-short-last-year, a truncated file for any year but the last
    is still an error. `run` loads years one at a time, so it has to remember
    which year was the last one asked for."""
    put_bronze(ready, 2000, stamps=year_stamps(2000, n_days=200))
    put_bronze(ready, 2001)
    with pytest.raises(ValueError, match="2000: expected stamps"):
        mirror.cmd_run(
            ready,
            TEST_VERSION,
            [2000, 2001],
            poll_s=0,
            allow_short_last=True,
            ewds=NoEwds(),
        )
    assert "2000" not in _loaded(ready)


def test_run_accepts_a_short_last_year_when_asked(ready):
    put_bronze(ready, 2001)
    put_bronze(ready, 2002, stamps=year_stamps(2002, n_days=200))
    mirror.cmd_run(
        ready,
        TEST_VERSION,
        [2001, 2002],
        poll_s=0,
        allow_short_last=True,
        ewds=NoEwds(),
    )
    records = mirror.loaded_years(ready)
    assert records["2001"]["complete"] is True
    assert records["2002"]["complete"] is False and records["2002"]["days"] == 200


def test_empty_file_in_bronze_does_not_count_as_downloaded(ready, tmp_path):
    """An upload that broke before its first block leaves a zero-byte blob under
    the year's name. The year must be requested again, not loaded from nothing."""
    ready.write_bytes(TEST_VERSION.bronze(2001), b"")
    ewds = FakeEwds({2001: ["successful"]}, tmp_path)
    mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds=ewds)
    assert [y for y, _ in ewds.submitted] == [2001]
    assert _loaded(ready) == ["2001"]


def test_years_outside_the_axis_are_refused_before_any_request(ready, tmp_path):
    ewds = FakeEwds({}, tmp_path)
    with pytest.raises(ValueError, match="outside the store's time axis"):
        mirror.cmd_run(ready, TEST_VERSION, [2001, 2005], poll_s=0, ewds=ewds)
    assert ewds.submitted == []


def test_fetch_stops_at_bronze(ready, tmp_path):
    ewds = FakeEwds({2001: ["successful"]}, tmp_path)
    mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, do_load=False, ewds=ewds)
    assert ready.size(TEST_VERSION.bronze(2001)) > 0
    assert _loaded(ready) == []


def test_href_streams_a_given_link_and_requests_nothing(ready, tmp_path):
    served = write_year_file(tmp_path / "held_by_ewds.nc", year_stamps(2001))
    mirror.cmd_run(
        ready, TEST_VERSION, [2001], poll_s=0, href=str(served), ewds=NoEwds()
    )
    assert _loaded(ready) == ["2001"]
    with pytest.raises(ValueError, match="exactly one year"):
        mirror.cmd_run(
            ready, TEST_VERSION, [2000, 2002], href=str(served), ewds=NoEwds()
        )


def test_broken_download_is_retried_then_raised(ready, tmp_path, monkeypatch):
    """EWDS drops long downloads now and then. Three breaks are retried; a fourth
    raises, and the year is neither in bronze nor loaded."""
    served = write_year_file(tmp_path / "served.nc", year_stamps(2001))
    calls = []

    def flaky(href, **kw):
        calls.append(href)
        if len(calls) < 3:
            raise requests.exceptions.ConnectionError("connection reset")
        return FakeResponse(href)

    monkeypatch.setattr(mirror.requests, "get", flaky)
    assert mirror._stream_to_bronze(ready, TEST_VERSION, 2001, str(served)) > 0
    assert len(calls) == 3

    def dead(href, **kw):
        raise requests.exceptions.ConnectionError("connection reset")

    monkeypatch.setattr(mirror.requests, "get", dead)
    with pytest.raises(OSError, match="broke 4 times"):
        mirror._stream_to_bronze(ready, TEST_VERSION, 2002, str(served))
    assert ready.size(TEST_VERSION.bronze(2002)) is None


def test_status_reports_request_file_and_record(ready, tmp_path):
    ewds = FakeEwds({2000: ["successful"]}, tmp_path)
    mirror.cmd_run(ready, TEST_VERSION, [2000], poll_s=0, ewds=ewds)
    done, not_started = mirror.status_rows(ready, TEST_VERSION, [2000, 2001])
    assert done["ewds_request"] == "req-2000-1" and done["attempts"] == 1
    assert done["days"] == 366 and done["complete"] is True
    assert done["loaded_at"] != "-"
    assert not_started == {
        "year": 2001,
        "ewds_request": "-",
        "attempts": 0,
        "bronze_gb": 0.0,
        "loaded_at": "-",
        "days": "-",
        "complete": "-",
        "load_s": "-",
        "peak_gb": "-",
    }
    mirror.cmd_status(ready, TEST_VERSION, [2000, 2001])  # the table prints
