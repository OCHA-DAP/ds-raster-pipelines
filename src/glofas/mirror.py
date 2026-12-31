"""Mirror the GloFAS consolidated reanalysis from EWDS into the team blob as one (cell, time) Zarr.

Why: EWDS serves the reanalysis one request at a time per key, caps a request at about one
year of days, and queues for hours. The cheapest request is the whole globe for one year
(about 2.5 GB, about 10 minutes of server time), so one request per year covers the record
once, and this module turns those files into a store any point can be read from in one small
fetch. Design and rejected layouts: docs/decisions/0004-glofas-reanalysis-mirror.md.

Layout, container `global`, one folder per GloFAS version:

    glofas/<v>/reanalysis/bronze/glofas_<v>_consolidated_<year>.nc   EWDS file as served (global, one year)
    glofas/<v>/reanalysis/bronze/_jobs.json                         EWDS request ids per year (resume ledger)
    glofas/<v>/reanalysis/q.zarr/_loaded/<year>.json                one record per loaded year (the load ledger)
    glofas/<v>/reanalysis/static/                                   ECMWF upstream-area and drain-direction files
    glofas/<v>/reanalysis/cells.parquet    one row per land cell: cell, row, col, lat, lon, uparea_km2, downstream_cell
    glofas/<v>/reanalysis/q.zarr           zarr v3 group: q (cell, time) float32 m3/s; time; lat; lon; uparea_km2

Cells are every land cell of the GloFAS grid (where the upstream-area map is finite), in
row-major order of the 0.05 degree grid, so a latitude band is a contiguous cell range and the
yearly load writes each band once. `q` is sharded 4,096 cells x 1,826 days (five years) with
inner chunks of 64 cells x 1,826 days: one point's whole history is about ten fetches of about
150 KB, and a new year rewrites one shard column, never the store.

Time is stored exactly as EWDS stamps it: `valid_time` marks the END of the 24 h averaging
window, so a year's file runs 2 January to 1 January of the next year, and the value at T is
the mean discharge over [T-1d, T]. The convention is written into the array attributes. The
time array counts days since 1979-01-01 for every version, so readers need one rule.

Every invariant is enforced while loading: the discharge NaN mask equals the land mask on
every day, the file's coordinates equal the index coordinates, the days are consecutive and
land inside the time axis. A violation raises before anything of that band is written, and
the year gets no load record.

Three ledgers make `run` resumable at any step: bronze/_jobs.json (EWDS request id, time and
attempt count per year), the bronze file itself, and q.zarr/_loaded/<year>.json (the load
record). A year interrupted mid-load has no record and is reloaded from bronze; the write is
idempotent.

Azure Blob serves no suffix byte ranges, and adlfs passes them through, so the shards keep
their chunk index at the START (`index_location="start"`); with the zarr default (end) every
partial shard read from blob fails with "Required Content-Range response header is missing".

Run it through run_glofas_mirror.py at the repo root, in the `glofas` uv environment. Meant
to run in Azure: from a laptop the uploads crawl.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import io
import json
import logging
import resource
import sys
import time

import netCDF4
import numpy as np
import pandas as pd
import requests
import zarr
from zarr.codecs import BloscCodec

from .ewds import DATASET, Ewds, ewds_key, reanalysis_request, reanalysis_year
from .storage import AzureStorage, LocalStorage

log = logging.getLogger(__name__)

# The time array counts days from here for every version: readers rely on it.
EPOCH = pd.Timestamp("1979-01-01")
GRID_SHAPE = (3000, 7200)  # 0.05 degree rows x columns
SHARD_CELLS, CHUNK_CELLS, CHUNK_DAYS = 4096, 64, 1826
# The EWDS netCDF chunk height (the same in v4 and v5 files): one band read is one row of its chunks
BAND_ROWS = 231
# Requests made for one year before the run stops and asks for a person
MAX_ATTEMPTS = 3
# PCRaster local drain direction codes -> (drow towards north, dcol towards east); 5 = pit/outlet
LDD = {
    1: (-1, -1),
    2: (-1, 0),
    3: (-1, 1),
    4: (0, -1),
    6: (0, 1),
    7: (1, -1),
    8: (1, 0),
    9: (1, 1),
}


@dataclasses.dataclass(frozen=True)
class Version:
    """What differs between GloFAS versions. Everything else in this module is shared."""

    name: str  # the folder name and what readers pass: "v4", "v5"
    system_version: str  # the EWDS request value
    static_url: str  # where ECMWF publishes the two static maps
    uparea_file: str
    ldd_file: str
    time_start: pd.Timestamp  # first EWDS stamp on the store's time axis
    time_end: pd.Timestamp  # last one
    # The version a file could be mistaken for: same grid, cells, variable and stamps.
    # A year's file is compared with that version's store before it is loaded.
    other: str | None = None
    # What EWDS writes in a file of this version (GRIB_configuration)
    file_label: str | None = None
    grid_shape: tuple[int, int] = GRID_SHAPE

    @property
    def prefix(self) -> str:
        return f"glofas/{self.name}/reanalysis"

    @property
    def first_year(self) -> int:
        return self.time_start.year

    @property
    def last_year(self) -> int:
        # the file of year Y ends with the stamp of 1 January Y+1
        return self.time_end.year - 1

    def bronze(self, year: int) -> str:
        return f"bronze/glofas_{self.name}_consolidated_{year}.nc"


VERSIONS = {
    # The v4 store exists on the dev blob with this axis; `init` refuses to touch a
    # store of another shape, so these dates cannot be changed without a rebuild.
    "v4": Version(
        name="v4",
        system_version="version_4_0",
        static_url="https://confluence.ecmwf.int/download/attachments/242067380/",
        uparea_file="uparea_glofas_v4_0.nc",
        ldd_file="ldd_glofas_v4_0.nc",
        time_start=pd.Timestamp("1979-01-02"),
        time_end=pd.Timestamp("2026-01-01"),
        other="v5",
        file_label="v4.0",
    ),
    # v5 starts on 1 January 1980, so its first stamp is 2 January 1980. The axis runs
    # past the present on purpose: unloaded days cost nothing to store, the load
    # records say which days hold data, and new years then load without a rebuild.
    "v5": Version(
        name="v5",
        system_version="version_5_0",
        # ECMWF serves this host over plain http only (its certificate names another host)
        static_url="http://cemsdata.data.compute.cci2.ecmwf.int/ancillary/glofas/",
        uparea_file="uparea_5.0.nc",
        ldd_file="ldd_5.0.nc",
        time_start=pd.Timestamp("1980-01-02"),
        time_end=pd.Timestamp("2031-01-01"),
        other="v4",
        file_label="v5.0",
    ),
}


def _rss_gb() -> float:
    rss = resource.getrusage(
        resource.RUSAGE_SELF
    ).ru_maxrss  # bytes on macOS, kilobytes on Linux
    return rss / 1e9 if sys.platform == "darwin" else rss / 1e6


def _now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def check_years(version: Version, years: list[int]) -> None:
    """Refuse years the store has no room for, before anything is requested."""
    outside = [y for y in years if not version.first_year <= y <= version.last_year]
    if outside:
        raise ValueError(
            f"GloFAS {version.name}: years {outside} are outside the store's time axis "
            f"({version.first_year} to {version.last_year})"
        )


# ---------------------------------------------------------------- static: aux files + cell index
def _only_variable(nc: netCDF4.Dataset, ndim: int, what: str) -> str:
    names = [v for v in nc.variables if nc[v].ndim == ndim]
    if len(names) != 1:
        raise ValueError(
            f"{what}: expected one {ndim}-D variable, found {names or 'none'}"
        )
    return names[0]


def _axis(nc: netCDF4.Dataset, short: str, long: str) -> np.ndarray:
    name = short if short in nc.variables else long
    return np.asarray(nc[name][:], dtype="float64")


def build_cell_index(
    area: np.ndarray, ldd: np.ndarray, lat: np.ndarray, lon: np.ndarray
) -> pd.DataFrame:
    """One row per land cell, in row-major order, with the cell each one drains into.

    area: upstream area in m2, NaN off land. ldd: PCRaster drain-direction codes, 0 off land.
    """
    if ldd.shape != area.shape or area.shape != (len(lat), len(lon)):
        raise ValueError(
            f"grid shapes differ: uparea {area.shape}, ldd {ldd.shape}, "
            f"lat {len(lat)}, lon {len(lon)}"
        )
    land = np.isfinite(area)
    if not land[ldd > 0].all() or (ldd[land] == 0).any():
        raise ValueError(
            "land mask differs between the upstream-area and drain-direction files"
        )
    rows, cols = np.nonzero(land)  # row-major order
    n = len(rows)
    cell_of = np.full(area.shape, -1, dtype="int64")
    cell_of[rows, cols] = np.arange(n)
    north = -1 if lat[0] > lat[-1] else 1  # row step that moves north
    down = np.full(n, -1, dtype="int64")
    codes = ldd[rows, cols]
    unknown = sorted(set(np.unique(codes).tolist()) - set(LDD) - {5})
    if unknown:
        raise ValueError(f"unknown drain-direction codes on land: {unknown}")
    for code, (dr, dc) in LDD.items():
        m = codes == code
        r2, c2 = rows[m] + dr * north, cols[m] + dc
        ok = (r2 >= 0) & (r2 < area.shape[0]) & (c2 >= 0) & (c2 < area.shape[1])
        d = np.full(m.sum(), -1, dtype="int64")
        d[ok] = cell_of[r2[ok], c2[ok]]
        down[m] = d
    return pd.DataFrame(
        {
            "cell": np.arange(n, dtype="int64"),
            "row": rows.astype("int32"),
            "col": cols.astype("int32"),
            "lat": lat[rows],
            "lon": lon[cols],
            "uparea_km2": (area[rows, cols] / 1e6).astype("float32"),
            "downstream_cell": down,
            "ldd": codes,
        }
    )


def cmd_static(storage, version: Version) -> None:
    """ECMWF's static maps -> storage, then cells.parquet from them. Skips what is there."""
    for f in (version.uparea_file, version.ldd_file):
        if storage.size(f"static/{f}"):
            log.info(f"static/{f} already in {storage.description}")
            continue
        with requests.get(version.static_url + f, stream=True, timeout=600) as r:
            r.raise_for_status()
            n = storage.upload_stream(
                f"static/{f}",
                r.iter_content(chunk_size=2**20),
                int(r.headers.get("Content-Length", 0)) or None,
            )
        log.info(f"static/{f}: {n / 1e6:.0f} MB stored")
    if storage.size("cells.parquet"):
        # never rebuilt: a store may already be laid out on this index
        log.info("cells.parquet already there; not rebuilt")
        return
    with storage.on_disk(f"static/{version.uparea_file}") as up_path, storage.on_disk(
        f"static/{version.ldd_file}"
    ) as ld_path:
        up, ld = netCDF4.Dataset(up_path), netCDF4.Dataset(ld_path)
        area = np.ma.filled(
            up[_only_variable(up, 2, version.uparea_file)][:], np.nan
        ).astype("float64")
        ldd = np.ma.filled(ld[_only_variable(ld, 2, version.ldd_file)][:], 0).astype(
            "int16"
        )
        lat, lon = _axis(up, "lat", "latitude"), _axis(up, "lon", "longitude")
        up.close()
        ld.close()
    if area.shape != version.grid_shape:
        raise ValueError(
            f"unexpected upstream-area grid {area.shape}, expected {version.grid_shape}"
        )
    idx = build_cell_index(area, ldd, lat, lon)
    buf = io.BytesIO()
    idx.to_parquet(buf, index=False)
    storage.write_bytes("cells.parquet", buf.getvalue())
    log.info(
        f"cells.parquet: {len(idx):,} land cells, lat {lat[0]}..{lat[-1]} ({len(lat)}), "
        f"lon {lon[0]}..{lon[-1]} ({len(lon)}), downstream resolved for "
        f"{(idx.downstream_cell >= 0).sum():,}, pits/outlets {(idx.ldd == 5).sum():,}"
    )


def load_index(storage) -> pd.DataFrame:
    if not storage.size("cells.parquet"):
        raise FileNotFoundError(
            f"no cells.parquet in {storage.description}: run `static` first"
        )
    return pd.read_parquet(io.BytesIO(storage.read_bytes("cells.parquet")))


# ---------------------------------------------------------------- init: the empty store
def describe_store(root, version: Version) -> list[str]:
    """Write what the store is on the store itself: metadata only, never data.

    A reader who has only the Zarr store, without this repo, should be able to tell what
    it holds, where it came from and under what licence, and which arrays are the cells'
    coordinates. Only attributes that are missing or different are written, so running it
    again changes nothing. Returns the names of what was changed.
    """
    wanted = {
        "": {
            "title": f"GloFAS {version.name} consolidated reanalysis: daily river "
            "discharge at every land cell",
            "summary": "A mirror of the Copernicus Emergency Management Service GloFAS "
            "historical simulation, rearranged as (cell, time) so that a cell's whole "
            "record is one small read. Values are as served, not altered.",
            "glofas_version": version.name,
            "source": f"Copernicus Early Warning Data Store, {DATASET}, system_version "
            f"{version.system_version}, product_type consolidated",
            "references": f"https://ewds.climate.copernicus.eu/datasets/{DATASET}",
            "institution": "Data: European Centre for Medium-Range Weather Forecasts, for "
            "the Copernicus Emergency Management Service. Mirror: OCHA Centre for "
            "Humanitarian Data",
            "license": "CEMS-FLOODS datasets licence",
            "loaded_years": "one record per loaded year under _loaded/; a day is "
            "loaded only if its year has a record",
        },
        "q": {
            "standard_name": "water_volume_transport_in_river_channel",
            "coordinates": "lat lon uparea_km2",
        },
        "lat": {
            "standard_name": "latitude",
            "long_name": "latitude of the cell centre",
            "units": "degrees_north",
        },
        "lon": {
            "standard_name": "longitude",
            "long_name": "longitude of the cell centre",
            "units": "degrees_east",
        },
        "uparea_km2": {"long_name": "upstream area of the cell", "units": "km2"},
        "time": {
            "standard_name": "time",
            "long_name": "end of the 24 h window the value is the mean of",
        },
    }
    changed = []
    for name, attrs in wanted.items():
        node = root[name] if name else root
        new = {k: v for k, v in attrs.items() if node.attrs.get(k) != v}
        if new:
            node.attrs.update(new)
            changed.append(name or "the store")
    return changed


def cmd_init(storage, version: Version) -> None:
    """Create the empty store. A store of the expected shape keeps its data and only gets
    any description it lacks (see describe_store); any other shape is an error."""
    idx = load_index(storage)
    n = len(idx)
    times = pd.date_range(version.time_start, version.time_end, freq="D")
    store = storage.zarr_store()
    try:
        existing = zarr.open_group(store, mode="r")
    except FileNotFoundError:
        existing = None
    if existing is not None:
        if existing["q"].shape == (n, len(times)):
            changed = describe_store(zarr.open_group(store, mode="r+"), version)
            log.info(
                f"q.zarr already exists with q {existing['q'].shape}, "
                + (
                    f"description added to {', '.join(changed)}"
                    if changed
                    else "nothing to do"
                )
            )
            return
        raise RuntimeError(
            f"q.zarr exists with shape {existing['q'].shape}, expected {(n, len(times))}. "
            "Refusing to touch it"
        )
    root = zarr.open_group(store, mode="w-")  # refuses to overwrite an existing store
    q = root.create_array(
        "q",
        shape=(n, len(times)),
        shards={"shape": (SHARD_CELLS, CHUNK_DAYS), "index_location": "start"},
        chunks=(CHUNK_CELLS, CHUNK_DAYS),
        dtype="float32",
        fill_value=np.nan,
        compressors=BloscCodec(cname="zstd", clevel=3, shuffle="shuffle"),
        dimension_names=("cell", "time"),
    )
    q.attrs.update(
        {
            "long_name": f"GloFAS {version.name} consolidated reanalysis, mean river "
            "discharge in the 24 h window ending at time",
            "units": "m3 s-1",
            "source": f"EWDS cems-glofas-historical, system_version {version.system_version}, "
            "hydrological_model lisflood, product_type consolidated, timespan time_mean",
            "time_convention": "end of window: the value at T is the mean over [T-1d, T], "
            "as EWDS stamps it; a year's file runs 2 Jan to 1 Jan",
            "cell_order": "row-major over the 0.05 degree grid, land cells only "
            "(uparea finite); see cells.parquet",
            "years_loaded": {},
        }
    )
    root.create_array(
        "time",
        data=((times - EPOCH).days).values.astype("int32"),
        dimension_names=("time",),
    ).attrs.update(
        {"units": f"days since {EPOCH.date()}", "calendar": "proleptic_gregorian"}
    )
    root.create_array(
        "lat",
        data=idx.lat.values.astype("float64"),
        dimension_names=("cell",),
        chunks=(2**20,),
    )
    root.create_array(
        "lon",
        data=idx.lon.values.astype("float64"),
        dimension_names=("cell",),
        chunks=(2**20,),
    )
    root.create_array(
        "uparea_km2",
        data=idx.uparea_km2.values,
        dimension_names=("cell",),
        chunks=(2**20,),
    )
    describe_store(root, version)
    log.info(
        f"q.zarr created: q {q.shape}, shards {q.shards}, chunks {q.chunks}, "
        f"time {times[0].date()}..{times[-1].date()}"
    )


# ---------------------------------------------------------------- fetch: EWDS -> bronze
def _jobs(storage) -> dict:
    if not storage.size("bronze/_jobs.json"):
        return {}
    return json.loads(storage.read_bytes("bronze/_jobs.json"))


def _save_jobs(storage, jobs: dict) -> None:
    storage.write_bytes("bronze/_jobs.json", json.dumps(jobs, indent=1).encode())


def _ledger_entry(jobs: dict, year: int) -> dict | None:
    """Ledger rows are {request_id, submitted, attempts}; rows written by the first version were bare ids."""
    e = jobs.get(str(year))
    if e is None:
        return None
    if isinstance(e, str):
        e = {"request_id": e, "submitted": None, "attempts": 1}
        jobs[str(year)] = e
    return e


def _check_attempts(jobs: dict, year: int, why: str) -> None:
    """Stop at MAX_ATTEMPTS requests for one year, whatever the reason for asking again:
    every request holds a place in the key's queue."""
    prev = _ledger_entry(jobs, year)
    if prev and prev["attempts"] >= MAX_ATTEMPTS:
        raise RuntimeError(
            f"{year}: not requesting again ({why}): {prev['attempts']} requests have "
            f"already been made for this year, the last one {prev['request_id']}. Look at "
            "it on the EWDS site, then remove the year from bronze/_jobs.json to start over."
        )


def _submit(
    ewds,
    storage,
    version: Version,
    jobs: dict,
    year: int,
    why: str,
    refreshes: str | None = None,
) -> dict:
    """Queue a request for the year and write it to the ledger before anything else happens.

    `refreshes` is the `loaded_at` of the load record this request is to replace, for a
    year that was loaded short. The first request of a refresh starts the count of
    attempts again: the requests that built the short year are not held against it.
    """
    prev = _ledger_entry(jobs, year)
    starts_refresh = refreshes is not None and (
        prev is None or prev.get("refreshes") != refreshes
    )
    if not starts_refresh:
        _check_attempts(jobs, year, why)
    request_id = ewds.submit(reanalysis_request(version.system_version, year))
    jobs[str(year)] = {
        "request_id": request_id,
        "submitted": _now().isoformat(timespec="seconds"),
        "attempts": 1 if starts_refresh or not prev else prev["attempts"] + 1,
    }
    if refreshes is not None:
        jobs[str(year)]["refreshes"] = refreshes
    _save_jobs(storage, jobs)
    log.info(f"{year}: EWDS request {request_id} ({why})")
    return jobs[str(year)]


_DEAD = ("failed", "dismissed", "rejected")


def _utc(stamp: str) -> dt.datetime:
    """A time EWDS or the ledger wrote. EWDS writes UTC without saying so."""
    t = dt.datetime.fromisoformat(stamp)
    return t if t.tzinfo else t.replace(tzinfo=dt.timezone.utc)


def _mirror_requests(active: list[dict], held=()) -> list[dict]:
    """Of the key's queued or running requests, the ones the mirror makes: one whole
    year of the whole globe, of any version. Each gets `system_version` and `year`.

    `held` are ids of requests this run made. One of those that is listed but not
    recognised means EWDS records the mirror's requests in a form this code does not
    know, and then no count of them can be trusted: that stops the run.
    """
    out = []
    for a in active:
        found = reanalysis_year(a["request"])
        if found:
            out.append({**a, "system_version": found[0], "year": found[1]})
        elif a["request_id"] in held:
            raise RuntimeError(
                f"EWDS lists request {a['request_id']}, which this run made, but not as "
                "a request the mirror makes. The mirror's requests on the key can "
                "therefore not be counted. Not requesting anything more. EWDS has it "
                f"as: {json.dumps(a['request'])[:600]}"
            )
    return out


def _adopt_lost_requests(
    ewds,
    storage,
    version: Version,
    jobs: dict,
    waiting: list[int],
    pending: dict[int, dict],
    refresh: dict[int, str],
) -> None:
    """Take up requests of this version that EWDS holds and the ledger does not.

    That happens when a submit reached EWDS and its answer did not come back, or when the
    ledger could not be written after it. A year that still needs a request gets the one
    EWDS already holds and is not requested again. A request for a year whose ledger
    request is alive is left alone, never dismissed: it is counted against max_queued
    until it ends.
    """
    for a in _mirror_requests(ewds.active()):
        y = a["year"]
        if a["system_version"] != version.system_version:
            continue
        entry = _ledger_entry(jobs, y)
        if entry and entry["request_id"] == a["request_id"]:
            continue
        if y in pending:
            old = ewds.job(entry["request_id"])
            if old is not None and old.get("status") not in _DEAD:
                log.warning(
                    f"{y}: EWDS holds a second request {a['request_id']} for this year "
                    f"beside {entry['request_id']} in the ledger. Left alone, and counted "
                    "until it ends"
                )
                continue
        elif y not in waiting:
            log.warning(
                f"{y}: EWDS holds request {a['request_id']} for a year this run does "
                "not need. Left alone, and counted until it ends"
            )
            continue
        jobs[str(y)] = {
            "request_id": a["request_id"],
            "submitted": _utc(a["created"]).isoformat(timespec="seconds"),
            "attempts": (entry["attempts"] + 1) if entry else 1,
        }
        if y in refresh:
            jobs[str(y)]["refreshes"] = refresh[y]
        _save_jobs(storage, jobs)
        if y in waiting:
            waiting.remove(y)
        pending[y] = jobs[str(y)]
        log.info(
            f"{y}: EWDS already holds request {a['request_id']}, which the ledger did "
            "not have. Taken up, nothing requested"
        )


def _check_no_hole(loaded: dict, years: list[int], refreshing=()) -> None:
    """Refuse to load a year while the year before it is loaded short.

    A short year stops before its 1 January stamp. Loading the next year beside it leaves
    those days missing in the middle of the loaded period, where readers refuse to read.
    """
    for y in years:
        prev = loaded.get(str(y - 1))
        if prev and prev.get("complete") is False and (y - 1) not in refreshing:
            raise RuntimeError(
                f"{y}: {y - 1} is loaded only up to {prev['last']}, so loading {y} would "
                f"leave days missing between them. Run again with --refresh-incomplete "
                f"and --start-year {y - 1}, which requests {y - 1} again first."
            )


def _in_bronze(storage, version: Version, year: int) -> bool:
    """A year counts as in bronze only with bytes behind it: clearing stale blocks before a
    staged upload leaves a zero-byte blob if the download then breaks before the commit.
    """
    return bool(storage.size(version.bronze(year)))


def _stream_to_bronze(
    storage,
    version: Version,
    year: int,
    href: str,
    attempts: int = 4,
    wait_s: int = 60,
) -> int:
    """EWDS drops long downloads now and then, so a broken stream is restarted from
    scratch, the partial upload of the failed try discarded. The last failure raises."""
    for i in range(1, attempts + 1):
        try:
            with requests.get(href, stream=True, timeout=3600) as r:
                r.raise_for_status()
                return storage.upload_stream(
                    version.bronze(year),
                    r.iter_content(chunk_size=2**20),
                    int(r.headers.get("Content-Length", 0)) or None,
                )
        except (
            requests.exceptions.ChunkedEncodingError,
            requests.exceptions.ConnectionError,
        ) as e:
            if i == attempts:
                raise OSError(
                    f"{year}: download from EWDS broke {attempts} times"
                ) from e
            log.warning(
                f"{year}: download broke on try {i} ({str(e)[:120]}), retrying in {wait_s} s"
            )
            time.sleep(wait_s)
    raise AssertionError("unreachable")


def cmd_run(
    storage,
    version: Version,
    years: list[int],
    poll_s: int = 60,
    href: str | None = None,
    do_load: bool = True,
    ewds_timeout_h: float = 6.0,
    allow_short_last: bool = False,
    max_queued: int = 2,
    protected_utc: tuple[dt.time, dt.time] | None = None,
    refresh_incomplete: bool = False,
    skip_version_check: bool = False,
    key_secret: str | None = None,
    ewds=None,
) -> None:
    """One pass per year, every step skipped when its ledger says it is done, so a stopped or
    frozen run is simply started again with the same years:

    1. loaded?    q.zarr/_loaded/<year>.json exists  -> nothing to do, unless the record
                  says the year ended early and `refresh_incomplete` is set (see below)
    2. in bronze? the year's file is there           -> go to 4
    3. EWDS:      request id in bronze/_jobs.json; poll it. A failed request, an id this key
                  cannot see, or one that has been running for more than ewds_timeout_h
                  is requested again, the last after dismissing the old request.
                  MAX_ATTEMPTS requests per year, then the run stops. On success the
                  result is streamed straight into bronze.
    4. load:      bronze -> q.zarr by latitude band, then the record is written

    At most `max_queued` mirror requests are kept at EWDS at a time on this key, and the
    next year is requested when one comes back. The count is taken from EWDS itself, so it
    includes requests of other runs, of other years and of the other GloFAS version, and
    requests the ledger lost (see _adopt_lost_requests). EWDS runs one request per key at a
    time, so two keeps it busy while a finished year is loaded, and anyone else using the
    same key waits behind two requests at most, not behind the whole backfill.

    Between the two times of `protected_utc` no request is made, new or again: those are
    the hours in which monitoring jobs need the key. Requests made before are still polled
    and collected.

    A year loaded short (`complete: false`, the product's last year at the time) is left
    as it is unless `refresh_incomplete` is set. Then it is requested again with a new
    request, the file in bronze is replaced, and the year is loaded over the old one. The
    old load record stays until the new file has passed every check, and the ledger entry
    of the new request says which record it replaces, so a stopped refresh carries on
    with its own request. The year after a short year is not loaded until the short year
    is complete: it would leave days missing between them.

    `href` streams a result link EWDS already holds (one year). `key_secret` ('scope/name') is a Databricks secret
    holding the Copernicus key to use in place of the shared team key. `ewds` is the client
    to use; by
    default one is made from the key in the environment.
    """
    check_years(version, years)
    if max_queued < 1:
        raise ValueError(f"max_queued must be at least 1, got {max_queued}")
    # the one year that may end early is fixed here: years are loaded one at a time below
    short_year = max(years) if allow_short_last else None
    loaded = loaded_years(storage) if do_load else {}
    short = {
        y: loaded[str(y)]
        for y in years
        if loaded.get(str(y), {}).get("complete") is False
    }
    # year -> loaded_at of the short record a new request is to replace
    refresh = (
        {y: r["loaded_at"] for y, r in short.items()} if refresh_incomplete else {}
    )
    todo = [y for y in years if str(y) not in loaded or y in refresh]
    for y in years:
        if y in todo:
            continue
        if y in short:
            log.info(
                f"{y}: loaded up to {short[y]['last']}, not to the end of the year. Left "
                "as it is: --refresh-incomplete requests it again"
            )
        else:
            log.info(f"{y}: already loaded, skipping")
    if do_load:
        _check_no_hole(loaded, todo, refreshing=refresh)  # before any request
    if href:
        if refresh:
            raise ValueError(
                "--href cannot be used with --refresh-incomplete: a refresh needs a new "
                "request"
            )
        if len(todo) != 1:
            raise ValueError("--href takes exactly one year that is not yet loaded")
        if _in_bronze(storage, version, todo[0]):
            log.info(f"{todo[0]}: already in bronze")
        else:
            n = _stream_to_bronze(storage, version, todo[0], href)
            log.info(
                f"{todo[0]}: {n / 1e9:.2f} GB streamed from the given link to bronze"
            )
        if do_load:
            cmd_load(
                storage,
                version,
                todo,
                short_year=short_year,
                skip_version_check=skip_version_check,
            )
        return
    jobs: dict = _jobs(storage)

    def in_bronze(y: int) -> bool:
        """For a refresh, only the file of the refresh's own request counts: the short
        file it replaces is in bronze under the same name."""
        if y in refresh:
            e = _ledger_entry(jobs, y)
            return bool(e and e.get("refreshes") == refresh[y] and e.get("in_bronze"))
        return _in_bronze(storage, version, y)

    need = [y for y in todo if not in_bronze(y)]
    for y in todo:
        if y not in need:
            log.info(f"{y}: already in bronze")
    pending: dict[int, dict] = {}  # requested, not yet in bronze
    slow: set[str] = set()  # requests already reported as slow
    why: dict[int, str] = {}  # the reason a year is requested again
    held_back = False  # whether the protected hours have been reported
    recognised = False  # whether EWDS has listed a request of this run as the mirror's

    def again(y: int, reason: str) -> None:
        """Put the year back in line for a request. It is made at the top of the loop,
        where the limit and the protected hours are looked at, never here."""
        _check_attempts(jobs, y, reason)  # stop now, not when the request would be made
        del pending[y]
        waiting.insert(0, y)
        why[y] = reason

    waiting: list[int] = []  # not requested yet
    if need:
        if ewds is None:
            log.info(
                "Copernicus key: "
                + (
                    f"Databricks secret {key_secret}"
                    if key_secret
                    else "the shared team key (CDSAPI_KEY or ~/.cdsapirc)"
                )
            )
            ewds = Ewds(ewds_key(key_secret))
        for y in need:
            # a year with a request in the ledger is already at EWDS: it is polled, not counted
            # against max_queued, so an interrupted run picks up exactly where it stopped.
            # For a refresh that is only the request made for this refresh.
            entry = _ledger_entry(jobs, y)
            if entry and (y not in refresh or entry.get("refreshes") == refresh[y]):
                pending[y] = entry
            else:
                waiting.append(y)
        _save_jobs(storage, jobs)
        _adopt_lost_requests(ewds, storage, version, jobs, waiting, pending, refresh)
    while todo:
        protected = bool(
            protected_utc and protected_utc[0] <= _now().time() < protected_utc[1]
        )
        if waiting and protected and not held_back:
            log.info(
                f"no request between {protected_utc[0]:%H:%M} and {protected_utc[1]:%H:%M} "
                f"UTC, when monitoring needs the key: {len(waiting)} year(s) wait"
            )
        held_back = protected and bool(waiting)
        if waiting and not protected and len(pending) < max_queued:
            held = {e["request_id"] for e in pending.values()}
            others = [
                a
                for a in _mirror_requests(ewds.active(), held)
                if a["request_id"] not in held
            ]
            room = max_queued - len(pending) - len(others)
            if room <= 0:
                log.info(
                    f"not requesting yet: {len(others)} other mirror request(s) on this "
                    f"key at EWDS, years {sorted(a['year'] for a in others)}"
                )
            while waiting and room > 0:
                y = waiting.pop(0)
                pending[y] = _submit(
                    ewds,
                    storage,
                    version,
                    jobs,
                    y,
                    why.pop(y, "refresh of a short year" if y in refresh else "new"),
                    refreshes=refresh.get(y),
                )
                room -= 1
                if not recognised:
                    # once per run: is the request just made in the key's list, in the
                    # form the count relies on? _mirror_requests raises if it is listed
                    # in another form. Not listed means EWDS had the result ready, so
                    # the next request is looked at.
                    made = pending[y]["request_id"]
                    recognised = any(
                        a["request_id"] == made
                        for a in _mirror_requests(ewds.active(), {made})
                    )
        progressed = False
        for y in list(todo):
            if y in waiting:
                continue
            if y in pending:
                e = pending[y]
                job = ewds.job(e["request_id"])
                if job is None:
                    if any(a["request_id"] == e["request_id"] for a in ewds.active()):
                        # the key's own list still has it: the lookup failed, not the request
                        log.warning(
                            f"{y}: request {e['request_id']} could not be looked up but "
                            "is still in the key's list at EWDS, polling again"
                        )
                        continue
                    again(
                        y,
                        f"request {e['request_id']} in the ledger is not visible to this key",
                    )
                    progressed = True
                    continue
                status = job.get("status")
                # a request waits in the queue for as long as EWDS is busy (hours, on a
                # slow day), and dismissing it there only sends the year to the back. So
                # the timeout counts the time it has been running, and a long wait in the
                # queue is reported, once, and left alone.
                queued_h = (
                    (_now() - _utc(e["submitted"])).total_seconds() / 3600
                    if e.get("submitted")
                    else 0.0
                )
                running_h = (
                    (_now() - _utc(job["started"])).total_seconds() / 3600
                    if status == "running" and job.get("started")
                    else 0.0
                )
                if status == "successful":
                    n = _stream_to_bronze(
                        storage, version, y, ewds.result_href(e["request_id"])
                    )
                    log.info(
                        f"{y}: {n / 1e9:.2f} GB streamed to bronze at {_now():%H:%MZ}"
                    )
                    if y in refresh:
                        e["in_bronze"] = _now().isoformat(timespec="seconds")
                        _save_jobs(storage, jobs)
                    del pending[y]
                    progressed = True
                    # back to the top before loading: a place at EWDS is free now, and
                    # the next request should be running there while this year loads
                    break
                elif status in _DEAD:
                    again(
                        y,
                        f"request {e['request_id']} {status}: {str(job.get('metadata', ''))[:300]}",
                    )
                    progressed = True
                    continue
                elif running_h > ewds_timeout_h:
                    # dismissed first: left there it would go on running, for nobody,
                    # ahead of the new request and of everyone else on the key
                    ewds.dismiss(e["request_id"])
                    again(
                        y,
                        f"request {e['request_id']} has been running for {running_h:.1f} h, "
                        "dismissed",
                    )
                    progressed = True
                    continue
                else:
                    if queued_h > ewds_timeout_h and e["request_id"] not in slow:
                        slow.add(e["request_id"])
                        log.warning(
                            f"{y}: request {e['request_id']} is {status} "
                            f"{queued_h:.1f} h after it was made. Left where it is"
                        )
                    continue
            if y not in pending and in_bronze(y):
                if (y - 1) in refresh and (y - 1) in todo:
                    continue  # loaded once the short year before it has been refreshed
                if do_load:
                    cmd_load(
                        storage,
                        version,
                        [y],
                        short_year=short_year,
                        replace=[y] if y in refresh else (),
                        skip_version_check=skip_version_check,
                    )
                todo.remove(y)
                progressed = True
        if todo and not progressed:
            log.info(
                f"{sorted(pending)} at EWDS, {len(waiting)} more to request, at {_now():%H:%MZ}"
            )
            time.sleep(poll_s)


def status_rows(storage, version: Version, years: list[int]) -> list[dict]:
    """The registry: per year, the EWDS request, the bronze file and the load record."""
    jobs, loaded = _jobs(storage), loaded_years(storage)
    sizes = storage.list_sizes("bronze")
    rows = []
    for y in years:
        e = _ledger_entry(jobs, y) or {}
        size = sizes.get(version.bronze(y).rsplit("/", 1)[1])
        rec = loaded.get(str(y), {})
        rows.append(
            {
                "year": y,
                "ewds_request": e.get("request_id", "-"),
                "attempts": e.get("attempts", 0),
                "bronze_gb": round(size / 1e9, 2) if size else 0.0,
                "loaded_at": rec.get("loaded_at", "-"),
                "days": rec.get("days", "-"),
                "complete": rec.get("complete", "-"),
                "load_s": rec.get("seconds", "-"),
                "peak_gb": rec.get("peak_rss_gb", "-"),
            }
        )
    return rows


def cmd_status(storage, version: Version, years: list[int]) -> None:
    lines = [
        f"{'year':>5} {'ewds request':38} {'att':>3} {'bronze GB':>9} {'loaded at':26} "
        f"{'days':>4} {'complete':>8} {'load s':>6} {'peak GB':>7}"
    ]
    for r in status_rows(storage, version, years):
        lines.append(
            f"{r['year']:>5} {r['ewds_request']:38} {r['attempts']:>3} {r['bronze_gb']:>9.2f} "
            f"{r['loaded_at']:26} {r['days']!s:>4} {r['complete']!s:>8} {r['load_s']!s:>6} "
            f"{r['peak_gb']!s:>7}"
        )
    log.info(
        f"GloFAS {version.name} mirror in {storage.description}\n" + "\n".join(lines)
    )


# ---------------------------------------------------------------- load: bronze -> zarr
def loaded_years(storage) -> dict:
    """The ledger of loaded years: one record per year under q.zarr/_loaded/, written after
    the year's last band. One object per year, so loads of different years cannot overwrite
    each other's record; the array attribute `years_loaded` is derived from these."""
    return {
        name.removesuffix(".json"): json.loads(
            storage.read_bytes(f"q.zarr/_loaded/{name}")
        )
        for name in storage.list_sizes("q.zarr/_loaded")
        if name.endswith(".json")
    }


def check_stamps(times: pd.DatetimeIndex, year: int, may_end_early: bool) -> bool:
    """Check a year's time stamps and say whether the year is complete.

    A year's file must hold consecutive days from 2 January to 1 January of the next year.
    With may_end_early it may stop before that; the caller records it as incomplete.
    """
    days = (times - EPOCH).days.values
    if not np.array_equal(days, np.arange(days[0], days[0] + len(days))):
        raise ValueError(f"{year}: file days are not consecutive")
    end = pd.Timestamp(year + 1, 1, 1)
    complete = times[-1] == end
    ends_early = times[-1] < end
    if times[0] != pd.Timestamp(year, 1, 2) or not (
        complete or (may_end_early and ends_early)
    ):
        hint = (
            ""
            if may_end_early or not ends_early
            else "; the product may end here: --allow-short-last-year accepts a last "
            "year that stops early"
        )
        raise ValueError(
            f"{year}: expected stamps {year}-01-02 .. {year + 1}-01-01, got "
            f"{times[0].date()} .. {times[-1].date()}{hint}"
        )
    return bool(complete)


def load_year_file(
    nc_path,
    year: int,
    q,
    time_axis: np.ndarray,
    idx: pd.DataFrame,
    may_end_early: bool = False,
    grid_shape: tuple[int, int] = GRID_SHAPE,
    band_rows: int = BAND_ROWS,
    before_first_write=None,
) -> dict:
    """Write one year's EWDS file into `q` by latitude band and return its load record.

    The stamps, the grid and the coordinates are checked before the first band is written.
    The land mask is checked band by band, each before that band is written, so a file
    refused there has its earlier bands in the store and no load record.
    `before_first_write(variable, times)` is called once, after the first set of checks
    and before the first band, with the file's discharge variable and its stamps.
    """
    t_wall = time.time()
    n_rows, n_cols = grid_shape
    rows, cols = idx.row.values, idx.col.values
    row_start = np.searchsorted(
        rows, np.arange(0, n_rows + 1)
    )  # first cell of each grid row
    nc = netCDF4.Dataset(nc_path, mode="r")
    try:
        v = nc[_only_variable(nc, 3, f"{year} file")]
        tv = nc[v.dimensions[0]]
        times = pd.to_datetime(
            [
                t.isoformat()
                for t in netCDF4.num2date(
                    tv[:], tv.units, only_use_cftime_datetimes=False
                )
            ]
        )
        complete = check_stamps(times, year, may_end_early)
        if not complete:
            log.info(
                f"{year}: file ends at {times[-1].date()}, {len(times)} days. Accepted as "
                "the product's last year and recorded as incomplete. run with "
                "--refresh-incomplete requests it again once the product has moved on"
            )
        t0 = int((times[0] - EPOCH).days - time_axis[0])
        if t0 < 0 or t0 + len(times) > len(time_axis):
            raise ValueError(f"{year}: days fall outside the store's time axis")
        flat = np.asarray(nc[v.dimensions[1]][:], dtype="float64")
        flon = np.asarray(nc[v.dimensions[2]][:], dtype="float64")
        if v.shape[1:] != grid_shape or (len(flat), len(flon)) != grid_shape:
            raise ValueError(
                f"{year}: grid {v.shape[1:]}, axes {len(flat)} x {len(flon)}, "
                f"expected {grid_shape}"
            )
        # every land cell's coordinates in the file must equal the index's (grid and
        # orientation); some latitude rows hold no land, so the axes themselves are not compared
        if not (
            np.allclose(flat[rows], idx.lat.values, atol=1e-9)
            and np.allclose(flon[cols], idx.lon.values, atol=1e-9)
        ):
            raise ValueError(
                f"{year}: file coordinates differ from the index coordinates at the land cells"
            )
        v.set_auto_mask(False)
        if before_first_write:
            before_first_write(v, times)
        for r0 in range(0, n_rows, band_rows):
            r1 = min(r0 + band_rows, n_rows)
            c0, c1 = int(row_start[r0]), int(row_start[r1])
            block = np.asarray(v[:, r0:r1, :], dtype="float32")  # (T, rows, columns)
            fin = np.isfinite(block)
            band_land = np.zeros((r1 - r0, n_cols), dtype=bool)
            band_land[rows[c0:c1] - r0, cols[c0:c1]] = True
            nan_on_land = int((~fin[:, band_land]).sum())
            finite_off_land = int(fin[:, ~band_land].sum())
            if nan_on_land or finite_off_land:
                raise ValueError(
                    f"{year} rows {r0}-{r1}: discharge NaN mask differs from the land mask "
                    f"(NaN on land {nan_on_land}, finite off land {finite_off_land}). "
                    "This band and the ones after it were not written, and the year has "
                    "no load record"
                )
            if c1 > c0:
                # index the (rows, cols, T) view so the (cells, T) result is one copy, not two
                q[c0:c1, t0 : t0 + len(times)] = block.transpose(1, 2, 0)[band_land]
            log.info(
                f"  {year} rows {r0:4d}-{r1:4d}: cells {c0:,}-{c1:,} written, rss {_rss_gb():.1f} GB"
            )
            del block, fin
    finally:
        nc.close()
    return {
        "days": len(times),
        "first": str(times[0].date()),
        "last": str(times[-1].date()),
        "complete": complete,
        # a year only gets a record when both counts are zero; kept so the record says so
        "nan_on_land": 0,
        "finite_off_land": 0,
        "coords_equal_index": True,
        "seconds": round(time.time() - t_wall),
        "peak_rss_gb": round(_rss_gb(), 2),
        "loaded_at": _now().isoformat(timespec="seconds"),
    }


VERSION_CHECK_CELLS = 10
# The attribute of the discharge variable in which EWDS writes the GloFAS version
FILE_LABEL = "GRIB_configuration"


class _CannotCompare(Exception):
    """The other version's store cannot be compared with: `why` says which state it is in."""


def check_file_version(
    variable,
    times: pd.DatetimeIndex,
    year: int,
    idx: pd.DataFrame,
    version: Version,
    storage,
    skip: bool = False,
    versions: dict | None = None,
) -> dict:
    """Refuse a file that holds another GloFAS version's data.

    v4 and v5 share the grid, the cells, the variable and the stamps, and EWDS has served
    one version under the other's name. Two things tell them apart:

    1. The file's own label. EWDS writes the GloFAS version on the discharge variable
       (`GRIB_configuration`: "v4.0", "v5.0"). A label that is not the version asked for
       refuses the file, always.
    2. The data. The file is compared with the other version's store, at the cells with
       the largest upstream area, on the days both hold. Two versions do not agree on
       every day of a year at any of those cells, so a file that does, at even one, is
       refused.

    The other store may not exist, or may not hold the year. A file whose label is right
    is then loaded on the label alone. A file with no label could not be checked at all,
    and that is an error unless `skip` says to load it anyway. Returns what was found,
    for the load record.
    """
    label = (
        str(variable.getncattr(FILE_LABEL))
        if FILE_LABEL in variable.ncattrs()
        else None
    )
    if label is not None and version.file_label is not None:
        if label != version.file_label:
            raise ValueError(
                f"{year}: this file says it is GloFAS {label} ({FILE_LABEL}), and "
                f"{version.file_label} ({version.system_version}) was asked for. Nothing "
                "was written."
            )
    labelled = label is not None and version.file_label is not None
    found = {"label": label}
    if version.other is None:
        return {
            **found,
            "done": False,
            "why": "no other version to mistake this one for",
        }
    if skip:
        log.warning(
            f"{year}: not comparing the file with the other version's store, as asked"
            + ("" if labelled else f". The file has no {FILE_LABEL} label either")
        )
        return {**found, "done": False, "why": "skipped on request"}
    other = (versions or VERSIONS)[version.other]
    try:
        return {
            **found,
            **_compare_with_other_store(variable, times, year, idx, other, storage),
        }
    except _CannotCompare as e:
        if labelled:
            log.info(
                f"{year}: not compared with the {other.name} store ({e}). Loaded on the "
                f"file's own label, {label}"
            )
            return {**found, "done": False, "why": str(e)}
        raise RuntimeError(
            f"{year}: cannot check that this file is {version.name} and not {other.name}: "
            f"it has no {FILE_LABEL} label, and {e}. --skip-version-check loads it "
            "without a check."
        ) from e


def _compare_with_other_store(
    variable,
    times: pd.DatetimeIndex,
    year: int,
    idx: pd.DataFrame,
    other: Version,
    storage,
) -> dict:
    """Compare a year's file with another version's store; see check_file_version."""
    there = storage.sibling(other.prefix)
    if not there.size("q.zarr/zarr.json"):
        raise _CannotCompare(f"there is no {other.name} store in {there.description}")
    if not there.size(f"q.zarr/_loaded/{year}.json"):
        raise _CannotCompare(f"the {other.name} store does not hold {year}")
    record = json.loads(there.read_bytes(f"q.zarr/_loaded/{year}.json"))
    root = zarr.open_group(there.zarr_store(read_only=True), mode="r")
    # positions in the index, which are the cell numbers of the store
    cells = np.sort(np.argsort(idx.uparea_km2.values)[-VERSION_CHECK_CELLS:])
    at = idx.iloc[cells]
    if (
        root["q"].shape[0] != len(idx)
        or not np.allclose(root["lat"][:][cells], at.lat.values, atol=1e-9)
        or not np.allclose(root["lon"][:][cells], at.lon.values, atol=1e-9)
    ):
        raise _CannotCompare(f"the {other.name} store has other cells than this one")
    both = (times >= pd.Timestamp(record["first"])) & (
        times <= pd.Timestamp(record["last"])
    )
    days = (times[both] - EPOCH).days.values - int(root["time"][0])
    theirs = root["q"].oindex[cells, days]
    equal = 0
    for i, (r, c) in enumerate(zip(at.row.values, at.col.values)):
        mine = np.asarray(variable[:, int(r), int(c)], dtype="float32")[both]
        equal += int(np.array_equal(mine, theirs[i], equal_nan=True))
    if equal:
        raise ValueError(
            f"{year}: this file holds {other.name} data: at {equal} of the {len(cells)} "
            f"cells with the largest upstream area it equals the {other.name} store on "
            f"every one of {int(both.sum())} days. Nothing was written."
        )
    return {
        "done": True,
        "against": other.name,
        "cells": len(cells),
        "days": int(both.sum()),
        "cells_equal": equal,
    }


def cmd_load(
    storage,
    version: Version,
    years: list[int],
    short_year: int | None = None,
    replace=(),
    skip_version_check: bool = False,
) -> None:
    """Load years from bronze into the store. `short_year` is the one year allowed to end early.

    A year that has a load record is skipped, unless it is in `replace`: then it is loaded
    again over what is there. Its old record is removed only when the new file has passed
    the checks made before the first write, and the new record is written last, so between
    the two the year has no record and readers do not see it.

    Each file is first compared with the other version's store (see check_file_version).
    The record says which version was asked for, with which request, and what the
    comparison found.
    """
    check_years(version, years)
    idx = load_index(storage)
    root = zarr.open_group(storage.zarr_store(), mode="r+")
    q = root["q"]
    time_axis = root["time"][:]
    if not np.array_equal(
        time_axis, np.arange(time_axis[0], time_axis[0] + len(time_axis))
    ):
        raise RuntimeError("store time axis is not consecutive days")
    for y in years:
        loaded = loaded_years(storage)
        if str(y) in loaded and y not in replace:
            log.info(f"{y}: already loaded ({loaded[str(y)]['loaded_at']}), skipping")
            continue
        _check_no_hole(loaded, [y])
        record = f"q.zarr/_loaded/{y}.json"
        checked: dict = {}

        def before_first_write(
            variable, times, y=y, record=record, had=str(y) in loaded, checked=checked
        ):
            checked.update(
                check_file_version(
                    variable, times, y, idx, version, storage, skip_version_check
                )
            )
            if had:
                storage.delete(record)

        # from local disk, not memory: the yearly file held in RAM for the whole load,
        # beside the Spark driver, was most of what hung a 14 GB node
        with storage.on_disk(version.bronze(y)) as nc_path:
            rec = load_year_file(
                nc_path,
                y,
                q,
                time_axis,
                idx,
                may_end_early=(y == short_year),
                grid_shape=version.grid_shape,
                before_first_write=before_first_write,
            )
        entry = _ledger_entry(_jobs(storage), y)
        rec["system_version"] = version.system_version
        # the request in the ledger when the year was loaded; none for a file put in
        # bronze by hand
        rec["request_id"] = entry["request_id"] if entry else None
        rec["version_check"] = checked
        storage.write_bytes(record, json.dumps(rec, indent=1).encode())
        # derived from the records, never hand-merged
        q.attrs["years_loaded"] = loaded_years(storage)
        log.info(f"{y}: loaded in {rec['seconds']} s, peak rss {rec['peak_rss_gb']} GB")


# ---------------------------------------------------------------- command line
def _flag(value: str) -> bool:
    """true/false as text, so a Databricks job parameter can carry it."""
    if value.lower() in ("true", "yes", "1"):
        return True
    if value.lower() in ("false", "no", "0"):
        return False
    raise argparse.ArgumentTypeError(f"expected true or false, got {value!r}")


# No request from half an hour before the first monitoring job asks EWDS for the day's
# forecast (10:00 UTC) until the last one has stopped waiting for it (16:00 UTC): two
# requests of about nine minutes made by 09:30 are done by 10:00.
PROTECTED_UTC = "09:30-16:00"


def _hours(value: str) -> tuple[dt.time, dt.time] | None:
    """'HH:MM-HH:MM' as two UTC times, or None for 'none'."""
    if value.lower() == "none":
        return None
    try:
        start, end = (dt.time.fromisoformat(x) for x in value.split("-"))
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"expected HH:MM-HH:MM or none, got {value!r}"
        ) from None
    if start >= end:
        raise argparse.ArgumentTypeError(
            f"the first time must be before the second, got {value!r}"
        )
    return start, end


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Mirror the GloFAS consolidated reanalysis from EWDS as one (cell, time) Zarr."
    )
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "--version",
        required=True,
        choices=sorted(VERSIONS),
        help="GloFAS version. No default: v4 and v5 are different stores.",
    )
    common.add_argument(
        "--mode",
        choices=["local", "dev", "prod"],
        default="local",
        help="Where the mirror is kept: a local folder (default), or the dev or prod blob",
    )
    common.add_argument(
        "--local-dir",
        default="test_local",
        help="Folder used by --mode local (default: test_local)",
    )
    common.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
        default="INFO",
    )
    years = argparse.ArgumentParser(add_help=False)
    years.add_argument("--start-year", type=int, required=True)
    years.add_argument(
        "--end-year", type=int, required=True, help="Last year, included"
    )
    short = argparse.ArgumentParser(add_help=False)
    short.add_argument(
        "--allow-short-last-year",
        nargs="?",
        const=True,
        default=False,
        type=_flag,
        help="Accept an end year whose file stops before the 1 January stamp (the "
        "product's last year); recorded as incomplete in its load record",
    )
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser(
        "static",
        parents=[common],
        help="ECMWF static maps -> storage; build cells.parquet",
    )
    sub.add_parser(
        "init", parents=[common], help="create the empty store; no-op if present"
    )
    fetch = sub.add_parser(
        "fetch",
        parents=[common, years],
        help="request from EWDS and stream to bronze, without loading",
    )
    unchecked = argparse.ArgumentParser(add_help=False)
    unchecked.add_argument(
        "--skip-version-check",
        nargs="?",
        const=True,
        default=False,
        type=_flag,
        help="Load without comparing each file with the other GloFAS version's store. "
        "Needed when that store does not exist or does not hold the year",
    )
    sub.add_parser(
        "load",
        parents=[common, years, short, unchecked],
        help="bronze -> store, for a rebuild",
    )
    run = sub.add_parser(
        "run",
        parents=[common, years, short, unchecked],
        help="the pipeline: request, stream to bronze, load, record; rerun to resume",
    )
    run.add_argument(
        "--refresh-incomplete",
        nargs="?",
        const=True,
        default=False,
        type=_flag,
        help="Request again, with a new request, the years in the range that were "
        "loaded short (complete: false), and load them over what is there",
    )
    for sp in (fetch, run):
        sp.add_argument(
            "--href",
            help="stream a result link EWDS already holds (one year) and request nothing",
        )
        sp.add_argument(
            "--poll", type=int, default=60, help="seconds between EWDS status polls"
        )
        sp.add_argument(
            "--max-queued",
            type=int,
            default=2,
            help="requests kept at EWDS at a time; others on the same key wait behind these",
        )
        sp.add_argument(
            "--key-secret",
            default=None,
            metavar="SCOPE/NAME",
            help="Databricks secret holding the Copernicus key to use, in place of the "
            "shared team key. The run stops if it cannot be read. Empty means the shared key",
        )
        sp.add_argument(
            "--protected-hours",
            type=_hours,
            default=_hours(PROTECTED_UTC),
            metavar="HH:MM-HH:MM",
            help="UTC hours in which no request is made, because monitoring jobs need "
            f"the key then. Default {PROTECTED_UTC}. 'none' makes requests at any hour",
        )
        sp.add_argument(
            "--ewds-timeout-h",
            type=float,
            default=6.0,
            help="dismiss a request that has been running for longer than this and make "
            "it again; one still waiting in the queue is reported and left alone",
        )
    sub.add_parser(
        "status",
        parents=[common, years],
        help="per year: EWDS request, bronze file, load record",
    )
    return p


def main(argv=None) -> int:
    a = _parser().parse_args(argv)
    logging.basicConfig(
        level=a.log_level,
        format="%(asctime)s %(levelname)s %(message)s",
        stream=sys.stdout,
        force=True,
    )
    # the Azure SDK logs every request and response at INFO, and on Databricks py4j logs
    # one line a second, which buries the run's own lines
    logging.getLogger("azure").setLevel(logging.WARNING)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    version = VERSIONS[a.version]
    if a.mode == "local":
        storage = LocalStorage(a.local_dir, version.prefix)
    else:
        storage = AzureStorage(a.mode, version.prefix)
    years = []
    if hasattr(a, "start_year"):
        if a.start_year > a.end_year:
            raise ValueError(
                f"--start-year {a.start_year} is after --end-year {a.end_year}"
            )
        years = list(range(a.start_year, a.end_year + 1))
    if a.cmd == "static":
        cmd_static(storage, version)
    elif a.cmd == "init":
        cmd_init(storage, version)
    elif a.cmd == "fetch":
        cmd_run(
            storage,
            version,
            years,
            poll_s=a.poll,
            href=a.href,
            do_load=False,
            ewds_timeout_h=a.ewds_timeout_h,
            max_queued=a.max_queued,
            protected_utc=a.protected_hours,
            key_secret=a.key_secret or None,
        )
    elif a.cmd == "load":
        cmd_load(
            storage,
            version,
            years,
            short_year=max(years) if a.allow_short_last_year else None,
            skip_version_check=a.skip_version_check,
        )
    elif a.cmd == "run":
        cmd_run(
            storage,
            version,
            years,
            poll_s=a.poll,
            href=a.href,
            ewds_timeout_h=a.ewds_timeout_h,
            allow_short_last=a.allow_short_last_year,
            max_queued=a.max_queued,
            protected_utc=a.protected_hours,
            refresh_incomplete=a.refresh_incomplete,
            skip_version_check=a.skip_version_check,
            key_secret=a.key_secret or None,
        )
    elif a.cmd == "status":
        cmd_status(storage, version, years)
    return 0
