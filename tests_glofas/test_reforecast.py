"""The reforecast mirror on a small grid: its cells, its store, what it loads and refuses,
and when it asks EWDS for a start date.

A reforecast request holds a Copernicus key for almost two hours and returns 25 GB, so
the tests count requests and check that nothing is written from a file that is not
exactly the start date asked for.
"""

import json

import numpy as np
import pytest
import zarr
from test_run import FakeResponse
from tiny_glofas import LAND, LAT, N_COLS
from tiny_reforecast import (
    CFG,
    START,
    V4_PAIR,
    block,
    make_zip,
    member_values,
    put_bronze,
    value,
)

from src.glofas import mirror, reforecast
from src.glofas.ewds import reforecast_blocks, reforecast_request
from src.glofas.storage import LocalStorage

# The cells of the test grid with at least 1,500 km2 upstream: (row, column) and the
# number each has in the reanalysis index, which counts every land cell.
CELLS = [(3, 4), (3, 5), (3, 6), (4, 6), (5, 6)]
REANALYSIS_NUMBERS = [5, 6, 7, 8, 9]


@pytest.fixture(autouse=True)
def downloads(monkeypatch):
    """Result links are local paths here; a 'download' reads the file. No sleeping."""
    monkeypatch.setattr(mirror.requests, "get", lambda href, **kw: FakeResponse(href))
    monkeypatch.setattr(mirror.time, "sleep", lambda s: None)


@pytest.fixture
def store(ready):
    """The reforecast's folder beside a built reanalysis index, with cells and an
    empty store."""
    storage = ready.sibling(CFG.prefix)
    reforecast.cmd_static(storage, CFG)
    reforecast.cmd_init(storage, CFG)
    return storage


def _q(storage):
    return zarr.open_group(storage.zarr_store(read_only=True), mode="r")["q"]


def _nothing_loaded(storage):
    assert reforecast.loaded_starts(storage) == {}
    assert np.isnan(_q(storage)[:]).all()


# ---------------------------------------------------------------- start dates
def test_start_dates_are_the_95_ewds_publishes():
    """The 1st, 5th ... 29th of each month, and February has no 29th."""
    starts = reforecast.start_dates()
    assert len(starts) == 95 and len(set(starts)) == 95
    assert starts[0] == "01-01" and starts[-1] == "12-29"
    assert "02-25" in starts and "02-29" not in starts
    with pytest.raises(ValueError, match="not reforecast start dates"):
        reforecast.check_starts(["08-01", "08-02"])


# ---------------------------------------------------------------- cells and store
def test_cells_are_the_reanalysis_cells_with_enough_upstream_area(store):
    """One cell number has to address both mirrors, so the reforecast keeps the
    reanalysis numbers of the cells it holds and drops the smaller ones."""
    idx = reforecast.load_index(store)
    assert list(idx.cell) == REANALYSIS_NUMBERS
    assert list(zip(idx.row, idx.col)) == CELLS
    assert (idx.uparea_km2 >= CFG.min_uparea_km2).all()


def test_cells_are_not_rebuilt(store):
    """The store's rows follow cells.parquet. Rebuilding it with another threshold
    under an existing store would silently move every row."""
    before = store.read_bytes("cells.parquet")
    reforecast.cmd_static(
        store, CFG.__class__(**{**vars(CFG), "min_uparea_km2": 100.0})
    )
    assert store.read_bytes("cells.parquet") == before


def test_static_needs_the_reanalysis_index(tmp_path):
    storage = LocalStorage(tmp_path, CFG.prefix)
    with pytest.raises(FileNotFoundError, match="reanalysis mirror"):
        reforecast.cmd_static(storage, CFG)


def test_store_has_one_start_date_per_file(store):
    """The layout decision in one test: every shard and chunk holds exactly one start
    date and all of its years, leads and members, so a request writes whole files
    once. The shard index is at the start, as partial reads from the blob need."""
    root = zarr.open_group(store.zarr_store(read_only=True), mode="r")
    q = root["q"]
    assert q.shape == (5, 95, 3, 2, 3)
    assert q.metadata.dimension_names == ("cell", "start", "year", "lead", "member")
    assert q.shards == (reforecast.SHARD_CELLS, 1, 3, 2, 3)
    assert q.chunks == (reforecast.CHUNK_CELLS, 1, 3, 2, 3)
    meta = json.loads((store.root / "q.zarr" / "q" / "zarr.json").read_text())
    sharding = [c for c in meta["codecs"] if c["name"] == "sharding_indexed"]
    assert sharding[0]["configuration"]["index_location"] == "start"
    assert root["cell_number"][:].tolist() == REANALYSIS_NUMBERS
    assert root["year"][:].tolist() == [2007, 2008, 2009]
    assert root["lead"][:].tolist() == [1, 2]
    assert root["member"][:].tolist() == [0, 1, 2]
    assert (root["start_month"][0], root["start_day"][0]) == (1, 1)
    assert root["start_month"].shape == (95,)
    assert root.attrs["reference_year"] == 2010
    assert root.attrs["license"] == "CEMS-FLOODS datasets licence"
    assert q.attrs["units"] == "m3 s-1"


def test_init_leaves_a_store_alone_and_refuses_another_reference_year(store):
    """Reforecasts from two reference years must never share a store: the same past
    date differs between them."""
    reforecast.cmd_init(store, CFG)  # the same again: nothing to do
    other = CFG.__class__(**{**vars(CFG), "reference_year": 2011})
    with pytest.raises(RuntimeError, match="Refusing to touch it"):
        reforecast.cmd_init(store, other)


# ---------------------------------------------------------------- load
def _expected(cfg=CFG):
    """What the store should hold for one start date: (cell, year, lead, member)."""
    out = np.empty((len(CELLS), cfg.n_years, len(cfg.lead_days), cfg.n_members))
    for ci, (r, c) in enumerate(CELLS):
        for yi, y in enumerate(cfg.years):
            for li, lead in enumerate(cfg.lead_days):
                for m in range(cfg.n_members):
                    out[ci, yi, li, m] = value(m, lead, y, r, c)
    return out.astype("float32")


def test_load_puts_every_value_where_it_belongs(store, tmp_path):
    """Five axes are easy to transpose. Every value in the files is different, so any
    mix-up of cell, year, lead or member shows."""
    put_bronze(store, tmp_path)
    reforecast.cmd_load(store, CFG, [START])
    q = _q(store)
    si = reforecast.START_DATES.index(START)
    assert np.array_equal(q[:, si], _expected())
    others = np.delete(q[:], si, axis=1)
    assert np.isnan(others).all()  # no other start date was touched
    record = reforecast.loaded_starts(store)[START]
    assert record["reference_date"] == "2010-08-01"
    assert record["years"] == [2007, 2009] and record["members"] == 3
    assert record["label"] == {"control": "v5.0", "perturbed": "v5.0"}
    assert record["complete"] is True


@pytest.mark.parametrize(
    "order",
    [
        ("number", "forecast_period", "forecast_reference_time"),
        ("forecast_period", "forecast_reference_time", "number"),
        ("forecast_reference_time", "number", "forecast_period"),
    ],
)
def test_load_reads_dimensions_by_name_not_by_position(store, tmp_path, order):
    """Only the control file's layout has been seen for real. Whatever order the
    perturbed file's dimensions come in, the store must come out the same."""
    put_bronze(store, tmp_path, perturbed={"order": order})
    reforecast.cmd_load(store, CFG, [START])
    assert np.array_equal(
        _q(store)[:, reforecast.START_DATES.index(START)], _expected()
    )


def _nan_at(row, col, members):
    values = member_values(CFG, members)
    values[:, 1, 2, row, col] = np.nan
    return values


@pytest.mark.parametrize(
    "wrong, message",
    [
        ({"perturbed": {"label": "v4.0"}}, "says it is GloFAS v4.0"),
        ({"control": {"years": (2006, 2007, 2008)}}, "expected forecasts started on"),
        ({"perturbed": {"lead_hours": [24, 72]}}, "expected lead times of 1 to 2 days"),
        ({"control": {"lat": LAT[::-1]}}, "coordinates differ"),
        (
            {"perturbed": {"values": _nan_at(4, 6, [1, 2])}},
            "missing values at the store",
        ),
        ({"control": {"values": _nan_at(3, 4, [0])}}, "missing values at the store"),
        ({"perturbed": False}, "expected one control and one perturbed"),
    ],
)
def test_wrong_file_is_refused_and_nothing_is_written(store, tmp_path, wrong, message):
    """Each of these loads without complaint into an array of the right shape. A file
    of another version, other years, other lead times, another grid, or with holes at
    the store's cells must leave the store exactly as it was, with no record."""
    put_bronze(store, tmp_path, **wrong)
    with pytest.raises(ValueError, match=message):
        reforecast.cmd_load(store, CFG, [START])
    _nothing_loaded(store)


def test_file_of_another_start_date_is_refused(store, tmp_path):
    """The zip for 5 August under the name of 1 August has the right shape, years and
    members. Only its dates say it is the wrong file."""
    make_zip(store._path(CFG.bronze(START)), tmp_path / "files", start="08-05")
    with pytest.raises(ValueError, match="expected forecasts started on 2007-08-01"):
        reforecast.cmd_load(store, CFG, [START])
    _nothing_loaded(store)


def test_wrong_member_numbers_are_refused(store, tmp_path, monkeypatch):
    monkeypatch.setattr(reforecast._Member, "members", lambda self: [1, 3])
    put_bronze(store, tmp_path)
    with pytest.raises(ValueError, match="expected members"):
        reforecast.cmd_load(store, CFG, [START])
    _nothing_loaded(store)


def test_hole_outside_the_stores_cells_does_not_matter(store, tmp_path):
    """Only the cells the store keeps are read. A small cell that is missing in the
    file is not this store's business."""
    assert LAND[0, 1] and (0, 1) not in CELLS
    put_bronze(store, tmp_path, control={"values": _nan_at(0, 1, [0])})
    reforecast.cmd_load(store, CFG, [START])
    assert START in reforecast.loaded_starts(store)


def test_loaded_start_date_is_not_loaded_again(store, tmp_path):
    put_bronze(store, tmp_path)
    reforecast.cmd_load(store, CFG, [START])
    store._path(CFG.bronze(START)).write_bytes(b"not a zip any more")
    reforecast.cmd_load(store, CFG, [START])  # skipped: the record is there


def test_zip_is_archived_only_after_the_record_is_written(store, tmp_path, monkeypatch):
    """From the Archive tier a file takes hours to read again. It goes there only once
    the start date is loaded and recorded, and not at all if the load failed."""
    seen = []
    monkeypatch.setattr(
        LocalStorage,
        "archive",
        lambda self, name: seen.append((name, START in reforecast.loaded_starts(self))),
    )
    put_bronze(store, tmp_path, start="08-05", control={"label": "v4.0"})
    with pytest.raises(ValueError):
        reforecast.cmd_load(store, CFG, ["08-05"])
    assert seen == []
    put_bronze(store, tmp_path)
    reforecast.cmd_load(store, CFG, [START])
    assert seen == [(CFG.bronze(START), True)]


def test_zip_with_another_versions_files_is_refused_unless_allowed(
    store, tmp_path, monkeypatch
):
    """On 1 January 2027 EWDS answered a request for version 5 with four files: the
    v5.0 pair and a v4.0 pair for the same start date. Nobody asked for the v4.0 pair,
    so such a zip stops the load until someone allows it. Once allowed, the store holds
    the v5.0 values, the v4.0 files are never taken out of the zip, and the record
    names them."""
    extracted = []
    real = reforecast.zipfile.ZipFile.extract
    monkeypatch.setattr(
        reforecast.zipfile.ZipFile,
        "extract",
        lambda self, name, folder: extracted.append(name) or real(self, name, folder),
    )
    put_bronze(store, tmp_path, also=V4_PAIR)
    with pytest.raises(ValueError, match="files of another GloFAS version"):
        reforecast.cmd_load(store, CFG, [START])
    _nothing_loaded(store)
    assert extracted == []
    reforecast.cmd_load(store, CFG, [START], allow_other_versions=True)
    assert np.array_equal(
        _q(store)[:, reforecast.START_DATES.index(START)], _expected()
    )
    assert all("version-5.0" in n for n in extracted) and len(extracted) == 2
    record = reforecast.loaded_starts(store)[START]
    assert record["other_version_files"] == [n for n, _ in V4_PAIR]


def test_record_says_when_the_zip_held_nothing_else(store, tmp_path):
    put_bronze(store, tmp_path)
    reforecast.cmd_load(store, CFG, [START])
    assert reforecast.loaded_starts(store)[START]["other_version_files"] == []


@pytest.mark.parametrize(
    "zip_files, message",
    [
        # the wanted version is not in the zip at all
        (
            {"control": False, "perturbed": False, "also": V4_PAIR},
            "expected one control and one perturbed netCDF file of GloFAS v5.0",
        ),
        # two files both claim to be the v5.0 control run
        (
            {"also": (("data_version-5.0-other_control.nc", "control"),)},
            "expected one control and one perturbed netCDF file of GloFAS v5.0",
        ),
        # a file whose name says neither its version nor which of the two it is
        ({"also": (("something_else.nc", "control"),)}, "names this does not know"),
    ],
)
def test_allowing_other_versions_does_not_allow_anything_else(
    store, tmp_path, zip_files, message
):
    """The flag lets one thing through: complete extra files of another version. A zip
    without exactly one v5.0 control and one v5.0 perturbed file, or with a file that
    cannot be told apart by name, is still refused."""
    put_bronze(store, tmp_path, **zip_files)
    with pytest.raises(ValueError, match=message):
        reforecast.cmd_load(store, CFG, [START], allow_other_versions=True)
    _nothing_loaded(store)


def test_run_passes_the_permission_on_to_the_load(store, tmp_path):
    """The job goes through `run`, not `load`: a zip already in bronze with a v4.0 pair
    in it stops the run by default and loads when the run is told to allow it. No
    request is made either way, so no Copernicus key is needed."""
    put_bronze(store, tmp_path, also=V4_PAIR)
    with pytest.raises(ValueError, match="files of another GloFAS version"):
        reforecast.cmd_run(store, CFG, [START], archive=False)
    _nothing_loaded(store)
    reforecast.cmd_run(store, CFG, [START], archive=False, allow_other_versions=True)
    assert START in reforecast.loaded_starts(store)


def test_flag_reads_the_text_a_job_parameter_sends():
    """Databricks passes every job parameter as text, so the job always sends
    --allow-other-versions with "true" or "false" after it."""
    parse = reforecast._parser().parse_args
    run = ["run", "--key-secret", "scope/name"]
    assert parse(run).allow_other_versions is False
    assert (
        parse(run + ["--allow-other-versions", "false"]).allow_other_versions is False
    )
    assert parse(run + ["--allow-other-versions", "true"]).allow_other_versions is True
    assert parse(["load", "--allow-other-versions"]).allow_other_versions is True


# ---------------------------------------------------------------- requests
def test_request_asks_for_what_ewds_says_it_holds():
    """The request is built from EWDS's own list for the date: its years, and its
    month and day of the past years, which in some reference years differ from the
    start date's. Only the lead times are ours."""
    b = {**block(CFG, START), "hmonth": ["07"], "hday": ["31"]}
    request = reforecast_request(b, "version_5_0", 2010, START, (1, 2))
    assert request == {
        "system_version": ["version_5_0"],
        "variable": ["average_river_discharge_in_the_last_24_hours"],
        "timespan": ["time_mean"],
        "product_type": ["control_reforecast", "ensemble_perturbed_reforecast"],
        "year": ["2010"],
        "month": ["08"],
        "day": ["01"],
        "hyear": ["2007", "2008", "2009"],
        "hmonth": ["07"],
        "hday": ["31"],
        "leadtime_hour": ["24", "48"],
        "data_format": "netcdf",
        "download_format": "unarchived",
    }


def test_start_dates_come_from_one_version_and_reference_year():
    other_year = {**block(CFG, "08-05"), "year": ["2009"]}
    other_version = {**block(CFG, "08-09"), "system_version": ["version_4_0"]}
    other_variable = {**block(CFG, "08-13"), "variable": ["soil_wetness_index"]}
    constraints = [
        block(CFG, START),
        block(CFG, START),  # EWDS lists some dates twice, identically
        other_year,
        other_version,
        other_variable,
    ]
    assert list(reforecast_blocks(constraints, "version_5_0", 2010)) == [START]
    differing = {**block(CFG, START), "hyear": ["2001"]}
    with pytest.raises(ValueError, match="twice, with different contents"):
        reforecast_blocks([block(CFG, START), differing], "version_5_0", 2010)


# ---------------------------------------------------------------- run
class FakeEwds:
    """EWDS with a script: per start date, the status of each request made for it."""

    def __init__(self, script, tmp_path, lost=None):
        self.script = {s: list(v) for s, v in script.items()}
        self.tmp_path = tmp_path
        self.submitted, self.dismissed, self.events = [], [], []
        self.status, self.requests = {}, {}
        self.most_at_once = 0
        self.lost = dict(lost or {})
        for request_id, request in self.lost.items():
            self.status[request_id] = "accepted"
            self.requests[request_id] = request

    def _start(self, request_id):
        return request_id.split("_")[1]

    def submit(self, request):
        start = f"{request['month'][0]}-{request['day'][0]}"
        n = sum(s == start for s, _ in self.submitted) + 1
        request_id = f"req_{start}_{n}"
        self.submitted.append((start, request_id))
        self.events.append(("ask", start))
        self.status[request_id] = self.script[start].pop(0)
        self.requests[request_id] = request
        self.most_at_once = max(
            self.most_at_once,
            sum(
                s in ("accepted", "running", "successful") for s in self.status.values()
            )
            - len([r for r in self.status if r in self.collected]),
        )
        return request_id

    collected: set = set()

    def job(self, request_id):
        if request_id in self.lost:
            self.status[request_id] = "successful"
        return {"status": self.status[request_id], "started": None, "metadata": "why"}

    def active(self):
        return [
            {
                "request_id": r,
                "status": status,
                "created": "2026-12-01T00:00:00.000000",
                "started": None,
                "request": self.requests[r],
            }
            for r, status in self.status.items()
            if status in ("accepted", "running")
        ]

    def result_href(self, request_id):
        assert self.status[request_id] == "successful"
        self.collected = self.collected | {request_id}
        start = self._start(request_id)
        return str(
            make_zip(
                self.tmp_path / f"served_{request_id}.zip",
                self.tmp_path / f"served_{request_id}",
                start=start,
            )
        )

    def dismiss(self, request_id):
        self.dismissed.append(request_id)
        self.status[request_id] = "dismissed"


def _published(*starts):
    return [block(CFG, s) for s in starts]


def test_run_requests_streams_loads_and_records(store, tmp_path):
    ewds = FakeEwds({START: ["successful"]}, tmp_path)
    reforecast.cmd_run(
        store, CFG, [START], poll_s=0, constraints=_published(START), ewds=ewds
    )
    assert ewds.submitted == [(START, f"req_{START}_1")]
    request = ewds.requests[f"req_{START}_1"]
    assert request["leadtime_hour"] == ["24", "48"]  # ours, not all EWDS holds
    assert request["hyear"] == ["2007", "2008", "2009"]
    assert list(reforecast.loaded_starts(store)) == [START]
    assert store.size(CFG.bronze(START)) > 0
    assert reforecast.loaded_starts(store)[START]["request_id"] == f"req_{START}_1"


def test_run_needs_its_own_key(store, monkeypatch):
    """A reforecast request holds a key for almost two hours, which the monitoring
    jobs on the shared key cannot wait out. With no secret given the run must stop,
    whatever key the environment offers."""
    monkeypatch.setenv("CDSAPI_KEY", "the shared key")
    with pytest.raises(OSError, match="does not run on the shared Copernicus key"):
        reforecast.cmd_run(store, CFG, [START], constraints=_published(START))
    with pytest.raises(SystemExit):
        reforecast._parser().parse_args(["run"])
    with pytest.raises(OSError, match="--key-secret is empty"):
        reforecast.main(["run", "--key-secret", "", "--local-dir", str(store.base_dir)])


def test_only_published_start_dates_are_requested(store, tmp_path, caplog):
    """EWDS publishes a start date some weeks after it. Asking for one that is not
    there yet would sit in the queue only to be refused, so the run reads what EWDS
    lists, says what is missing, and carries on with the rest."""
    ewds = FakeEwds({START: ["successful"]}, tmp_path)
    with caplog.at_level("WARNING"):
        reforecast.cmd_run(
            store,
            CFG,
            [START, "12-29"],
            poll_s=0,
            constraints=_published(START),
            ewds=ewds,
        )
    assert [s for s, _ in ewds.submitted] == [START]
    assert list(reforecast.loaded_starts(store)) == [START]
    assert any("12-29" in r.message for r in caplog.records)


def test_other_years_at_ewds_stop_the_run_before_any_request(store, tmp_path):
    """If EWDS's years for the reference year are not the ones the store was made for,
    every file would be refused after two hours in the queue. Stop before asking."""
    b = {**block(CFG, START), "hyear": ["2006", "2007", "2008"]}
    ewds = FakeEwds({START: ["successful"]}, tmp_path)
    with pytest.raises(ValueError, match="EWDS holds years 2006 to 2008"):
        reforecast.cmd_run(store, CFG, [START], poll_s=0, constraints=[b], ewds=ewds)
    assert ewds.submitted == []


def test_next_start_date_is_requested_before_the_last_one_is_loaded(
    store, tmp_path, monkeypatch
):
    """EWDS takes almost two hours per request, and a load takes a good part of an
    hour. The next request has to be running while the load is, and there must never
    be more than the limit at EWDS."""
    starts = ["08-01", "08-05", "08-09"]
    ewds = FakeEwds({s: ["successful"] for s in starts}, tmp_path)
    real_load = reforecast.load_start_files

    def load_start_files(control, perturbed, cfg, start, *args, **kwargs):
        ewds.events.append(("load", start))
        return real_load(control, perturbed, cfg, start, *args, **kwargs)

    monkeypatch.setattr(reforecast, "load_start_files", load_start_files)
    reforecast.cmd_run(
        store,
        CFG,
        starts,
        poll_s=0,
        max_queued=1,
        constraints=_published(*starts),
        ewds=ewds,
    )
    assert ewds.events == [
        ("ask", "08-01"),
        ("ask", "08-05"),
        ("load", "08-01"),
        ("ask", "08-09"),
        ("load", "08-05"),
        ("load", "08-09"),
    ]
    assert ewds.most_at_once == 1


def test_rerun_asks_for_nothing_and_a_stopped_run_polls_its_own_request(
    store, tmp_path
):
    ewds = FakeEwds({START: ["successful"]}, tmp_path)
    kwargs = dict(poll_s=0, constraints=_published(START, "08-05"), ewds=ewds)
    reforecast.cmd_run(store, CFG, [START], **kwargs)
    reforecast.cmd_run(store, CFG, [START], **kwargs)
    assert len(ewds.submitted) == 1

    # a request for 08-05 is in the ledger from a run that stopped: polled, not remade
    ewds.status["req_08-05_9"] = "successful"
    ledger = json.loads(store.read_bytes("bronze/_jobs.json"))
    ledger["08-05"] = {"request_id": "req_08-05_9", "submitted": None, "attempts": 1}
    store.write_bytes("bronze/_jobs.json", json.dumps(ledger).encode())
    reforecast.cmd_run(store, CFG, ["08-05"], **kwargs)
    assert len(ewds.submitted) == 1
    assert sorted(reforecast.loaded_starts(store)) == [START, "08-05"]


def test_request_the_ledger_lost_is_taken_up_not_made_again(store, tmp_path):
    """A second request for the same start date would take two more hours of the key."""
    b = block(CFG, START)
    lost = reforecast_request(b, CFG.system_version, CFG.reference_year, START, (1, 2))
    ewds = FakeEwds({}, tmp_path, lost={f"lost_{START}_1": lost})
    reforecast.cmd_run(store, CFG, [START], poll_s=0, constraints=[b], ewds=ewds)
    assert ewds.submitted == []
    assert reforecast.loaded_starts(store)[START]["request_id"] == f"lost_{START}_1"


def test_failed_request_is_made_again_three_times_at_most(store, tmp_path):
    ewds = FakeEwds({START: ["failed", "successful"]}, tmp_path)
    reforecast.cmd_run(
        store, CFG, [START], poll_s=0, constraints=_published(START), ewds=ewds
    )
    assert len(ewds.submitted) == 2

    ewds = FakeEwds({"08-05": ["failed"] * 5}, tmp_path)
    with pytest.raises(RuntimeError, match="3 requests have already been made"):
        reforecast.cmd_run(
            store, CFG, ["08-05"], poll_s=0, constraints=_published("08-05"), ewds=ewds
        )
    assert len(ewds.submitted) == 3


# ---------------------------------------------------------------- command line
def test_main_builds_and_reports_on_local_storage(ready, monkeypatch, capsys):
    """`main` uses the real v5 definition; here its folder and grid are the test's."""
    monkeypatch.setattr(
        reforecast, "Reforecast", lambda reference_year: CFG
    )  # the test grid, whatever year is asked for
    args = ["--local-dir", str(ready.base_dir)]
    reforecast.main(["static"] + args)
    reforecast.main(["init"] + args)
    capsys.readouterr()
    reforecast.main(["status", "--first", "08-01", "--last", "08-09"] + args)
    report = capsys.readouterr().out  # main logs to stdout
    assert "0 of 95 start dates loaded" in report
    assert all(s in report for s in ("08-01", "08-05", "08-09"))
    with pytest.raises(ValueError, match="is after --last"):
        reforecast.main(["status", "--first", "08-09", "--last", "08-01"] + args)
    assert N_COLS == 8  # the grid these tests were written for


def test_main_hands_the_flag_to_run_and_to_load(store, tmp_path, monkeypatch):
    """The Databricks job starts `main`, so the flag has to get from the command line
    into the run and the load. A zip with a v4.0 pair in it is in storage already, so
    neither makes a request."""
    monkeypatch.setattr(reforecast, "Reforecast", lambda reference_year: CFG)
    where = ["--local-dir", str(store.base_dir)]
    one = ["--first", START, "--last", START]
    run = ["run", "--key-secret", "scope/name"]
    put_bronze(store, tmp_path, also=V4_PAIR)
    with pytest.raises(ValueError, match="files of another GloFAS version"):
        reforecast.main(run + one + where + ["--allow-other-versions", "false"])
    with pytest.raises(ValueError, match="files of another GloFAS version"):
        reforecast.main(["load"] + one + where)
    _nothing_loaded(store)
    reforecast.main(run + one + where + ["--allow-other-versions", "true"])
    assert list(reforecast.loaded_starts(store)) == [START]
    put_bronze(store, tmp_path, start="08-05", also=V4_PAIR)
    reforecast.main(
        ["load", "--first", "08-05", "--last", "08-05", "--allow-other-versions"]
        + where
    )
    assert sorted(reforecast.loaded_starts(store)) == [START, "08-05"]
