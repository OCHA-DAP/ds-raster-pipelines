"""The resumable run: when it asks EWDS for a year, and when it must not.

EWDS is replaced by a scripted stand-in. Every request made there holds a place
in the queue of a key the whole team shares, so these tests count requests.
"""

import datetime as dt
import json

import pytest
import requests
from tiny_glofas import TEST_VERSION, put_bronze, write_year_file, year_stamps

from src.glofas import mirror
from src.glofas.ewds import reanalysis_request, reanalysis_year


class FakeEwds:
    """EWDS with a script: per year, the statuses its requests go through.

    `script[year]` is a list with one entry per request made for that year. Each
    entry is the status that request reports when polled.

    `already_there` are requests the key holds that this run did not make, as
    (request_id, request, lists): the request is queued for that many listings
    of the key's requests, then it has ended. `lost` are requests this run's
    ledger should have and does not, as {request_id: request}: queued until
    the run polls them, then successful.
    """

    def __init__(self, script, tmp_path, invisible=(), already_there=(), lost=None):
        self.script = {y: list(s) for y, s in script.items()}
        self.tmp_path = tmp_path
        self.invisible = set(invisible)
        self.submitted, self.dismissed = [], []
        self.status = {}
        self.requests = {}
        self.collected = set()
        self.most_at_once = 0
        self.started = {}
        self.lists_left = {}
        self.others_at_submit = []
        for request_id, request, lists in already_there:
            self.status[request_id] = "accepted"
            self.requests[request_id] = request
            self.lists_left[request_id] = lists
        self.lost = dict(lost or {})
        for request_id, request in self.lost.items():
            self.status[request_id] = "accepted"
            self.requests[request_id] = request

    def _at_ewds(self):
        """The mirror's requests that are queued, running, or done but not yet downloaded."""
        return [
            r
            for r, status in self.status.items()
            if reanalysis_year(self.requests.get(r, {}))
            and (
                status in ("accepted", "running")
                or (status == "successful" and r not in self.collected)
            )
        ]

    def submit(self, request):
        year = int(request["year"][0])
        request_id = f"req-{year}-{sum(y == year for y, _ in self.submitted) + 1}"
        self.submitted.append((year, request_id))
        self.others_at_submit.append(len(self.lists_left))
        self.status[request_id] = self.script[year].pop(0)
        self.requests[request_id] = request
        self.most_at_once = max(self.most_at_once, len(self._at_ewds()))
        return request_id

    def active(self):
        out = [
            {
                "request_id": r,
                "status": status,
                "created": "2026-12-01T00:00:00.000000",
                "started": None,
                "request": self.requests[r],
            }
            for r, status in self.status.items()
            if status in ("accepted", "running") and r in self.requests
        ]
        for r in list(self.lists_left):
            self.lists_left[r] -= 1
            if self.lists_left[r] <= 0:
                del self.lists_left[r]
                self.status[r] = "successful"
                self.collected.add(r)  # its owner took it; not this run's business
        return out

    def job(self, request_id):
        if request_id in self.invisible:
            return None
        if request_id in self.lost:
            self.status[request_id] = "successful"
        return {
            "status": self.status[request_id],
            "started": self.started.get(request_id),
            "metadata": "why it ended",
        }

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


def test_next_request_is_made_before_the_year_that_came_back_is_loaded(
    ready, tmp_path, monkeypatch
):
    """Loading a year takes minutes, and so does a request at EWDS. Asking for
    the next year only after the load would leave EWDS idle for the length of
    every load, and the backfill on the shared key would take that much longer."""
    events = []
    ewds = FakeEwds({y: ["successful"] for y in (2000, 2001, 2002)}, tmp_path)
    real_submit, real_load = ewds.submit, mirror.load_year_file

    def submit(request):
        events.append(("ask", int(request["year"][0])))
        return real_submit(request)

    def load_year_file(nc_path, year, *args, **kwargs):
        events.append(("load", year))
        return real_load(nc_path, year, *args, **kwargs)

    ewds.submit = submit
    monkeypatch.setattr(mirror, "load_year_file", load_year_file)
    mirror.cmd_run(
        ready, TEST_VERSION, [2000, 2001, 2002], poll_s=0, max_queued=1, ewds=ewds
    )
    assert events == [
        ("ask", 2000),
        ("ask", 2001),
        ("load", 2000),
        ("ask", 2002),
        ("load", 2001),
        ("load", 2002),
    ]
    assert ewds.most_at_once == 1  # and still never more than the limit at EWDS


def _request(year, version=TEST_VERSION):
    return reanalysis_request(version.system_version, year)


def test_request_the_ledger_lost_is_taken_up_not_made_again(ready, tmp_path):
    """A submit can reach EWDS without its id reaching the ledger: the answer is
    lost, or the ledger cannot be written. The next run must find that request
    in the key's list and use it. Asking again would leave two requests for one
    year in a queue the team shares."""
    ewds = FakeEwds({}, tmp_path, lost={"lost-2001-1": _request(2001)})
    mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds=ewds)
    assert ewds.submitted == []
    assert _ledger(ready)["2001"] == {
        "request_id": "lost-2001-1",
        "submitted": "2026-12-01T00:00:00+00:00",
        "attempts": 1,
    }
    assert _loaded(ready) == ["2001"]


def test_lost_request_replaces_a_dead_one_in_the_ledger_and_is_counted(ready, tmp_path):
    """The ledger's request failed, and the request made after it never reached
    the ledger. The lost one is taken up, and it counts as an attempt."""
    ewds = FakeEwds({}, tmp_path, lost={"lost-2001-2": _request(2001)})
    ewds.status["req-2001-1"] = "failed"
    ready.write_bytes(
        "bronze/_jobs.json",
        json.dumps(
            {"2001": {"request_id": "req-2001-1", "submitted": None, "attempts": 1}}
        ).encode(),
    )
    mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds=ewds)
    assert ewds.submitted == []
    assert _ledger(ready)["2001"]["request_id"] == "lost-2001-2"
    assert _ledger(ready)["2001"]["attempts"] == 2


def test_requests_of_other_runs_on_the_key_count_towards_the_limit(ready, tmp_path):
    """The limit protects everyone else on the key, so it has to count what EWDS
    holds, not what this run made. Two runs for different years, or for v4 and
    v5, must not put four requests in the queue."""
    other_version = "version_4_0"
    ewds = FakeEwds(
        {2000: ["successful"], 2001: ["successful"]},
        tmp_path,
        already_there=[
            ("other-run-1990", reanalysis_request(other_version, 1990), 3),
            ("other-run-1991", reanalysis_request(other_version, 1991), 5),
        ],
    )
    mirror.cmd_run(ready, TEST_VERSION, [2000, 2001], poll_s=0, max_queued=2, ewds=ewds)
    assert ewds.most_at_once == 2
    assert ewds.dismissed == []  # another run's requests are never dismissed
    assert _loaded(ready) == ["2000", "2001"]


def test_other_jobs_requests_on_the_key_are_not_the_mirrors(ready, tmp_path):
    """Monitoring jobs ask the same dataset, with the same key, for a few days
    over one basin. Those are not counted and not touched."""
    monitoring = {
        **_request(2001),
        "product_type": "intermediate",
        "area": [5, 41, 1, 46],
    }
    ewds = FakeEwds(
        {2000: ["successful"], 2001: ["successful"]},
        tmp_path,
        already_there=[
            ("monitoring-1", monitoring, 99),
            ("monitoring-2", monitoring, 99),
        ],
    )
    mirror.cmd_run(ready, TEST_VERSION, [2000, 2001], poll_s=0, max_queued=2, ewds=ewds)
    assert [y for y, _ in ewds.submitted] == [2000, 2001]
    # both were asked while the two monitoring requests were still queued
    assert ewds.others_at_submit == [2, 2]
    assert ewds.dismissed == []


def test_run_stops_if_ewds_lists_its_own_request_in_a_form_it_does_not_know(
    ready, tmp_path, monkeypatch
):
    """The count of the key's requests rests on recognising the mirror's own
    requests in the list EWDS gives. If EWDS ever records them differently, the
    count would quietly be zero and the limit would stop holding. The run's own
    request is the test: listed but not recognised, the run stops."""
    ewds = FakeEwds({2000: ["accepted"], 2001: ["accepted"]}, tmp_path)
    real_active = ewds.active

    def active():
        return [
            {**a, "request": {**a["request"], "year": "2000/to/2000"}}
            for a in real_active()
        ]

    ewds.active = active
    # the run must stop before it waits for anything
    monkeypatch.setattr(mirror.time, "sleep", lambda s: pytest.fail("the run went on"))
    with pytest.raises(RuntimeError, match="can therefore not be counted"):
        mirror.cmd_run(
            ready, TEST_VERSION, [2000, 2001], poll_s=0, max_queued=2, ewds=ewds
        )
    assert [y for y, _ in ewds.submitted] == [2000]  # nothing after the first


def test_request_that_cannot_be_looked_up_but_is_listed_is_not_made_again(
    ready, tmp_path
):
    """One failed lookup is not proof that a request is gone. If the key's own
    list still has it, it is polled again, not requested a second time."""
    ewds = FakeEwds({2001: ["accepted"]}, tmp_path)
    looked_up = []
    real_job = ewds.job

    def job(request_id, **kw):
        looked_up.append(request_id)
        if len(looked_up) == 1:
            return None  # EWDS answers 404 once
        ewds.status[request_id] = "successful"
        return real_job(request_id)

    ewds.job = job
    mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds=ewds)
    assert ewds.submitted == [(2001, "req-2001-1")]
    assert _loaded(ready) == ["2001"]


def _old_request_in_ledger(storage, request_id):
    storage.write_bytes(
        "bronze/_jobs.json",
        json.dumps(
            {
                "2001": {
                    "request_id": request_id,
                    "submitted": "2000-01-01T00:00:00+00:00",
                    "attempts": 1,
                }
            }
        ).encode(),
    )


def test_request_running_too_long_is_dismissed_before_it_is_made_again(ready, tmp_path):
    """A request that has run for longer than the timeout is taken out of EWDS
    first. Left there it would go on running, for nobody, ahead of everything
    else on the key."""
    ewds = FakeEwds({2001: ["successful"]}, tmp_path)
    ewds.status["req-stuck"] = "running"
    ewds.started["req-stuck"] = "2000-01-01T00:10:00.000000"  # as EWDS writes it
    _old_request_in_ledger(ready, "req-stuck")
    mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds_timeout_h=6, ewds=ewds)
    assert ewds.dismissed == ["req-stuck"]
    assert [r for _, r in ewds.submitted] == ["req-2001-1"]
    assert _loaded(ready) == ["2001"]


def test_request_waiting_long_in_the_queue_is_left_there(ready, tmp_path, caplog):
    """On a slow day a request waits for hours before EWDS starts it. Dismissing
    it then sends the year to the back of the queue, and three such days would
    stop the run. However long it has waited, it is reported and left alone."""
    ewds = FakeEwds({}, tmp_path)
    ewds.status["req-2001-queued"] = "accepted"
    _old_request_in_ledger(ready, "req-2001-queued")
    polls = []
    real_job = ewds.job

    def job(request_id):
        polls.append(request_id)
        if len(polls) == 4:
            ewds.status[request_id] = "successful"
        return real_job(request_id)

    ewds.job = job
    with caplog.at_level("WARNING"):
        mirror.cmd_run(
            ready, TEST_VERSION, [2001], poll_s=0, ewds_timeout_h=6, ewds=ewds
        )
    assert ewds.dismissed == [] and ewds.submitted == []
    assert _ledger(ready)["2001"]["attempts"] == 1
    assert _loaded(ready) == ["2001"]
    # said once, not at every poll
    assert sum("Left where it is" in r.message for r in caplog.records) == 1


def test_request_that_only_just_started_running_is_not_dismissed(ready, tmp_path):
    """The timeout counts from when EWDS started the request, not from when it
    was made: one that waited a day and then started is given its full time."""
    ewds = FakeEwds({}, tmp_path)
    ewds.status["req-2001-late"] = "running"
    ewds.started["req-2001-late"] = mirror._now().isoformat()
    _old_request_in_ledger(ready, "req-2001-late")
    real_job = ewds.job

    def job(request_id):
        out = real_job(request_id)
        ewds.status[request_id] = "successful"  # done by the next poll
        return out

    ewds.job = job
    mirror.cmd_run(ready, TEST_VERSION, [2001], poll_s=0, ewds_timeout_h=6, ewds=ewds)
    assert ewds.dismissed == [] and ewds.submitted == []
    assert _loaded(ready) == ["2001"]


class Clock:
    """The time of day the run sees. Every wait between polls moves it on."""

    def __init__(self, monkeypatch, start, step_minutes=30):
        self.now = dt.datetime.fromisoformat(start).replace(tzinfo=dt.timezone.utc)
        self.step = dt.timedelta(minutes=step_minutes)
        monkeypatch.setattr(mirror, "_now", lambda: self.now)
        monkeypatch.setattr(mirror.time, "sleep", self.sleep)

    def sleep(self, seconds):
        self.now += self.step


MONITORING = (dt.time(9, 30), dt.time(16, 0))


def test_no_request_is_made_in_the_protected_hours(ready, tmp_path, monkeypatch):
    """Monitoring jobs ask the same key for the day's forecast between 10:00 and
    16:00 UTC and give up if they wait too long. A run that is going at 09:30
    stops asking, and asks again from 16:00."""
    clock = Clock(monkeypatch, "2026-12-30T09:00:00")
    ewds = FakeEwds({y: ["successful"] for y in (2000, 2001, 2002)}, tmp_path)
    asked_at = []
    real_submit = ewds.submit

    def submit(request):
        asked_at.append(clock.now.time())
        clock.sleep(0)  # a request takes a while
        return real_submit(request)

    ewds.submit = submit
    mirror.cmd_run(
        ready,
        TEST_VERSION,
        [2000, 2001, 2002],
        poll_s=0,
        max_queued=1,
        protected_utc=MONITORING,
        ewds=ewds,
    )
    assert asked_at == [dt.time(9, 0), dt.time(16, 0), dt.time(16, 30)]
    assert _loaded(ready) == ["2000", "2001", "2002"]


def test_request_made_before_the_protected_hours_is_still_collected(
    ready, tmp_path, monkeypatch
):
    """Holding back new requests must not strand one that is already there: its
    result is collected and loaded at any hour."""
    Clock(monkeypatch, "2026-12-30T12:00:00")
    ewds = FakeEwds({}, tmp_path)
    ewds.status["req-2001-early"] = "successful"
    _old_request_in_ledger(ready, "req-2001-early")
    mirror.cmd_run(
        ready, TEST_VERSION, [2001], poll_s=0, protected_utc=MONITORING, ewds=ewds
    )
    assert ewds.submitted == []
    assert _loaded(ready) == ["2001"]


def test_failed_request_is_not_made_again_until_the_protected_hours_end(
    ready, tmp_path, monkeypatch
):
    """Asking again is a request like any other, so it waits too."""
    clock = Clock(monkeypatch, "2026-12-30T15:00:00")
    ewds = FakeEwds({2001: ["successful"]}, tmp_path)
    ewds.status["req-2001-failed"] = "failed"
    _old_request_in_ledger(ready, "req-2001-failed")
    asked_at = []
    real_submit = ewds.submit
    ewds.submit = lambda request: (
        asked_at.append(clock.now.time()),
        real_submit(request),
    )[1]
    mirror.cmd_run(
        ready, TEST_VERSION, [2001], poll_s=0, protected_utc=MONITORING, ewds=ewds
    )
    assert asked_at == [dt.time(16, 0)]
    assert _ledger(ready)["2001"]["attempts"] == 2


def test_too_many_requests_stops_the_run_at_once_in_the_protected_hours(
    ready, tmp_path, monkeypatch
):
    """The run must not sit through the protected hours only to fail when they end."""
    clock = Clock(monkeypatch, "2026-12-30T10:00:00")
    ewds = FakeEwds({}, tmp_path)
    ewds.status["req-2001-failed"] = "failed"
    ready.write_bytes(
        "bronze/_jobs.json",
        json.dumps(
            {
                "2001": {
                    "request_id": "req-2001-failed",
                    "submitted": None,
                    "attempts": 3,
                }
            }
        ).encode(),
    )
    with pytest.raises(RuntimeError, match="3 requests have already been made"):
        mirror.cmd_run(
            ready, TEST_VERSION, [2001], poll_s=0, protected_utc=MONITORING, ewds=ewds
        )
    assert clock.now.time() == dt.time(10, 0)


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
