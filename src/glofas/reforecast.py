"""Mirror of the GloFAS reforecast from the Copernicus Early Warning Data Store (EWDS).

The reforecast is the forecast re-run for past dates: for each of 95 start dates in the
calendar (the 1st, 5th, 9th ... 29th of each month), the forecast started on that day in
each of the 20 years before the reference year. It is what a trigger's skill is measured
on. EWDS serves it one start date per request, about 1 hour 45 minutes in the queue and a
25 GB zip each, so this keeps one copy in the team blob, as one array a cell's whole
reforecast can be read from.

    glofas/<v>/reforecast/cells.parquet    one row per cell of the store, with its cell
                                           number in the reanalysis mirror
    glofas/<v>/reforecast/q.zarr           q[cell, start, year, lead, member] float32 m3/s
    glofas/<v>/reforecast/q.zarr/_loaded/  one record per loaded start date: <MM-DD>.json
    glofas/<v>/reforecast/bronze/          the zip files as served, and _jobs.json

Only cells with at least `min_uparea_km2` upstream are kept, and the lead times asked for.
Design and rejected layouts: docs/decisions/0006-glofas-reforecast-mirror.md.

Every file of the store holds one start date, so a request writes whole files once. A
start date is assembled in memory and checked before any of it is written; it needs about
19 GB of memory and 50 GB of local disk at 250 km2, so it runs on a larger node than the
reanalysis mirror does.

The run must be given its own Copernicus key (--key-secret). It never uses the team's
shared key: a reforecast request holds a key for longer than the monitoring jobs on the
shared key can wait.
"""

from __future__ import annotations

import argparse
import dataclasses
import datetime as dt
import io
import json
import logging
import pathlib
import re
import sys
import tempfile
import time
import zipfile

import netCDF4
import numpy as np
import pandas as pd
import zarr
from zarr.codecs import BloscCodec

from . import mirror
from .ewds import (
    REFORECAST,
    Ewds,
    ewds_key,
    fetch_constraints,
    reforecast_blocks,
    reforecast_request,
    same_request,
)
from .mirror import FILE_LABEL, GRID_SHAPE
from .storage import AzureStorage, LocalStorage

log = logging.getLogger(__name__)

SHARD_CELLS, CHUNK_CELLS = 4096, 32
REFERENCE_YEAR = 2026
START_DAYS = (1, 5, 9, 13, 17, 21, 25, 29)


@dataclasses.dataclass(frozen=True)
class Reforecast:
    """What is mirrored. One store holds one GloFAS version and one reference year."""

    name: str = "v5"  # the folder name: glofas/<name>/reforecast
    system_version: str = "version_5_0"  # the EWDS request value
    file_label: str | None = "v5.0"  # what EWDS writes in a file of this version
    # Reforecasts of the same past date differ between reference years, because the
    # weather model behind them changes. A store never mixes them.
    reference_year: int = REFERENCE_YEAR
    n_years: int = 20
    lead_days: tuple[int, ...] = tuple(range(1, 16))
    n_perturbed: int = 10
    min_uparea_km2: float = 250.0
    grid_shape: tuple[int, int] = GRID_SHAPE

    @property
    def prefix(self) -> str:
        return f"glofas/{self.name}/reforecast"

    @property
    def reanalysis_prefix(self) -> str:
        return f"glofas/{self.name}/reanalysis"

    @property
    def years(self) -> tuple[int, ...]:
        return tuple(range(self.reference_year - self.n_years, self.reference_year))

    @property
    def n_members(self) -> int:
        return 1 + self.n_perturbed  # the control run, then the perturbed members

    @property
    def shape(self) -> tuple[int, int, int, int]:
        """(start, year, lead, member): everything but the cells."""
        return (len(START_DATES), self.n_years, len(self.lead_days), self.n_members)

    def bronze(self, start: str) -> str:
        return f"bronze/glofas_{self.name}_reforecast_{self.reference_year}-{start}.zip"


def start_dates() -> list[str]:
    """The reforecast's start dates as MM-DD: the 1st, 5th ... 29th of each month, with no
    29 February."""
    return [
        f"{m:02d}-{d:02d}"
        for m in range(1, 13)
        for d in START_DAYS
        if not (m == 2 and d == 29)
    ]


START_DATES = start_dates()


def check_starts(starts: list[str]) -> None:
    unknown = [s for s in starts if s not in START_DATES]
    if unknown:
        raise ValueError(
            f"not reforecast start dates: {unknown}. Start dates are the 1st, 5th, 9th, "
            "13th, 17th, 21st, 25th and 29th of each month, as MM-DD"
        )


# ---------------------------------------------------------------- static: the cells
def cmd_static(storage, cfg: Reforecast) -> None:
    """Build cells.parquet: the reanalysis mirror's cells with enough upstream area.

    `cell` keeps each cell's number in the reanalysis mirror, so one number addresses
    both stores. The file is never rebuilt once it exists: the store's rows follow it.
    """
    if storage.size("cells.parquet"):
        log.info("cells.parquet already there, kept")
        return
    reanalysis = storage.sibling(cfg.reanalysis_prefix)
    if not reanalysis.size("cells.parquet"):
        raise FileNotFoundError(
            f"no cells.parquet in {reanalysis.description}: the reforecast takes its "
            "cells from the reanalysis mirror, which has to be built first"
        )
    full = pd.read_parquet(io.BytesIO(reanalysis.read_bytes("cells.parquet")))
    if not np.array_equal(full.cell.values, np.arange(len(full))):
        raise ValueError("the reanalysis index is not numbered 0..n-1 in order")
    idx = full[full.uparea_km2 >= cfg.min_uparea_km2].reset_index(drop=True)
    if idx.empty:
        raise ValueError(f"no cell has {cfg.min_uparea_km2} km2 upstream")
    buf = io.BytesIO()
    idx.to_parquet(buf, index=False)
    storage.write_bytes("cells.parquet", buf.getvalue())
    log.info(
        f"cells.parquet: {len(idx):,} of {len(full):,} land cells have at least "
        f"{cfg.min_uparea_km2:g} km2 upstream"
    )


def load_index(storage) -> pd.DataFrame:
    if not storage.size("cells.parquet"):
        raise FileNotFoundError(
            f"no cells.parquet in {storage.description}: run `static` first"
        )
    return pd.read_parquet(io.BytesIO(storage.read_bytes("cells.parquet")))


# ---------------------------------------------------------------- init: the empty store
def cmd_init(storage, cfg: Reforecast) -> None:
    """Create the empty store. A store of the expected shape and reference year is left
    alone; any other is an error."""
    idx = load_index(storage)
    shape = (len(idx), *cfg.shape)
    store = storage.zarr_store()
    try:
        existing = zarr.open_group(store, mode="r")
    except FileNotFoundError:
        existing = None
    if existing is not None:
        there = (existing["q"].shape, existing.attrs.get("reference_year"))
        if there == (shape, cfg.reference_year):
            log.info(f"q.zarr already exists with q {shape}, nothing to do")
            return
        raise RuntimeError(
            f"q.zarr exists with shape {there[0]} for reference year {there[1]}, expected "
            f"{shape} for {cfg.reference_year}. Refusing to touch it"
        )
    root = zarr.open_group(store, mode="w-")  # refuses to overwrite an existing store
    q = root.create_array(
        "q",
        shape=shape,
        # one start date per file, so a request writes whole files and none is rewritten
        shards={
            "shape": (SHARD_CELLS, 1, *cfg.shape[1:]),
            "index_location": "start",
        },
        chunks=(CHUNK_CELLS, 1, *cfg.shape[1:]),
        dtype="float32",
        fill_value=np.nan,
        compressors=BloscCodec(cname="zstd", clevel=3, shuffle="shuffle"),
        dimension_names=("cell", "start", "year", "lead", "member"),
    )
    q.attrs.update(
        {
            "long_name": f"GloFAS {cfg.name} reforecast, mean river discharge in the 24 h "
            "window ending `lead` days after the start",
            "standard_name": "water_volume_transport_in_river_channel",
            "units": "m3 s-1",
            "coordinates": "cell_number lat lon uparea_km2 start_month start_day",
            "time_convention": "the forecast starts at 00 UTC on (year, start_month, "
            "start_day). The value at lead L is the mean over the 24 hours ending L days "
            "after that, the end-of-window stamp EWDS and the reanalysis mirror use",
        }
    )
    root.attrs.update(
        {
            "title": f"GloFAS {cfg.name} reforecast: daily river discharge at cells with "
            f"at least {cfg.min_uparea_km2:g} km2 upstream",
            "summary": "A mirror of the Copernicus Emergency Management Service GloFAS "
            "reforecast, rearranged so that a cell's whole reforecast is a few small "
            "reads. Values are as served, not altered.",
            "glofas_version": cfg.name,
            "reference_year": cfg.reference_year,
            "min_uparea_km2": cfg.min_uparea_km2,
            "source": f"Copernicus Early Warning Data Store, {REFORECAST}, system_version "
            f"{cfg.system_version}, reference year {cfg.reference_year}, control and "
            "perturbed reforecasts",
            "references": f"https://ewds.climate.copernicus.eu/datasets/{REFORECAST}",
            "institution": "Data: European Centre for Medium-Range Weather Forecasts, for "
            "the Copernicus Emergency Management Service. Mirror: OCHA Centre for "
            "Humanitarian Data",
            "license": "CEMS-FLOODS datasets licence",
            "loaded_starts": "one record per loaded start date under _loaded/; a start "
            "date is loaded only if it has a record",
        }
    )

    def coordinate(name, data, dim, **attrs):
        chunks = (2**20,) if dim == "cell" else (len(data),)
        root.create_array(
            name, data=data, dimension_names=(dim,), chunks=chunks
        ).attrs.update(attrs)

    coordinate(
        "cell_number",
        idx.cell.values.astype("int32"),
        "cell",
        long_name="the cell's number in the reanalysis mirror of the same version",
    )
    coordinate(
        "lat",
        idx.lat.values.astype("float64"),
        "cell",
        standard_name="latitude",
        long_name="latitude of the cell centre",
        units="degrees_north",
    )
    coordinate(
        "lon",
        idx.lon.values.astype("float64"),
        "cell",
        standard_name="longitude",
        long_name="longitude of the cell centre",
        units="degrees_east",
    )
    coordinate(
        "uparea_km2",
        idx.uparea_km2.values.astype("float32"),
        "cell",
        long_name="upstream area of the cell",
        units="km2",
    )
    months = np.array([int(s[:2]) for s in START_DATES], dtype="int8")
    days = np.array([int(s[3:]) for s in START_DATES], dtype="int8")
    coordinate("start_month", months, "start", long_name="month the forecast starts in")
    coordinate("start_day", days, "start", long_name="day of the month it starts on")
    coordinate(
        "year",
        np.array(cfg.years, dtype="int16"),
        "year",
        long_name="year the forecast starts in",
    )
    coordinate(
        "lead",
        np.array(cfg.lead_days, dtype="int16"),
        "lead",
        long_name="days from the start to the end of the 24 h window",
        units="days",
    )
    coordinate(
        "member",
        np.arange(cfg.n_members, dtype="int8"),
        "member",
        long_name="0 is the control run, the others the perturbed members",
    )
    log.info(
        f"q.zarr created: q {q.shape} (cell, start, year, lead, member), shards "
        f"{q.shards}, chunks {q.chunks}, reference year {cfg.reference_year}"
    )


# ---------------------------------------------------------------- load: zip -> zarr
def loaded_starts(storage) -> dict:
    """The ledger of loaded start dates: one record each under q.zarr/_loaded/, written
    after the start date's last shard."""
    return {
        name.removesuffix(".json"): json.loads(
            storage.read_bytes(f"q.zarr/_loaded/{name}")
        )
        for name in storage.list_sizes("q.zarr/_loaded")
        if name.endswith(".json")
    }


def _hours(variable) -> np.ndarray:
    """A lead-time axis in hours, whatever unit the file counts it in."""
    per_hour = {
        "hours": 1,
        "days": 1 / 24,
        "minutes": 60,
        "seconds": 3600,
        "milliseconds": 3.6e6,
        "microseconds": 3.6e9,
        "nanoseconds": 3.6e12,
    }
    units = str(getattr(variable, "units", "")).split(" ")[0]
    if units not in per_hour:
        raise ValueError(
            f"lead times are in {units or 'no unit'}, which this loader does not know"
        )
    return np.asarray(variable[:], dtype="float64") / per_hour[units]


def _dates(variable) -> list[dt.date]:
    return [
        dt.date(t.year, t.month, t.day)
        for t in netCDF4.num2date(
            np.atleast_1d(variable[:]),
            variable.units,
            only_use_cftime_datetimes=False,
        )
    ]


class _Member:
    """One of the two files of a start date, read one (lead, year) field at a time."""

    PERIOD, START, MEMBER = "forecast_period", "forecast_reference_time", "number"

    def __init__(self, path, what: str):
        self.what = what
        self.nc = netCDF4.Dataset(path, mode="r")
        names = [v for v in self.nc.variables if self.nc[v].ndim >= 4]
        if len(names) != 1:
            raise ValueError(
                f"{what}: expected one discharge variable, found {names or 'none'}"
            )
        self.v = self.nc[names[0]]
        self.v.set_auto_mask(False)
        self.dims = self.v.dimensions
        self.lat, self.lon = self.dims[-2], self.dims[-1]
        missing = [d for d in (self.PERIOD, self.START) if d not in self.dims]
        if missing or len(self.dims) not in (4, 5):
            raise ValueError(
                f"{what}: dimensions {self.dims}, expected {self.PERIOD}, {self.START}, "
                f"latitude and longitude, and {self.MEMBER} for the perturbed members"
            )

    @property
    def label(self) -> str | None:
        return (
            str(self.v.getncattr(FILE_LABEL))
            if FILE_LABEL in self.v.ncattrs()
            else None
        )

    def members(self) -> list[int]:
        """The member numbers in the file: [0] for the control run."""
        if self.MEMBER in self.dims:
            return [int(x) for x in self.nc[self.MEMBER][:]]
        if self.MEMBER in self.nc.variables:
            return [int(x) for x in np.atleast_1d(self.nc[self.MEMBER][:])]
        return [0]

    def field(self, lead_i: int, year_i: int) -> np.ndarray:
        """(members, rows, columns) for one lead time and one year."""
        at = {self.PERIOD: lead_i, self.START: year_i}
        block = np.asarray(
            self.v[tuple(at.get(d, slice(None)) for d in self.dims)], dtype="float32"
        )
        left = [d for d in self.dims if d not in at]
        if self.MEMBER not in left:
            return block[None]
        return np.moveaxis(block, left.index(self.MEMBER), 0)

    def close(self) -> None:
        self.nc.close()


def check_member(m: _Member, cfg: Reforecast, start: str, idx: pd.DataFrame) -> None:
    """Refuse a file that is not this start date of this reforecast on this grid."""
    what = f"{cfg.reference_year}-{start} {m.what}"
    if m.label is not None and cfg.file_label is not None and m.label != cfg.file_label:
        raise ValueError(
            f"{what}: this file says it is GloFAS {m.label} ({FILE_LABEL}), and "
            f"{cfg.file_label} ({cfg.system_version}) was asked for"
        )
    month, day = int(start[:2]), int(start[3:])
    want = [dt.date(y, month, day) for y in cfg.years]
    got = _dates(m.nc[m.START])
    if got != want:
        raise ValueError(
            f"{what}: expected forecasts started on {want[0]} .. {want[-1]} "
            f"({len(want)} years), got {got[0]} .. {got[-1]} ({len(got)})"
        )
    hours = _hours(m.nc[m.PERIOD])
    if not np.array_equal(hours, [24 * d for d in cfg.lead_days]):
        raise ValueError(
            f"{what}: expected lead times of {cfg.lead_days[0]} to {cfg.lead_days[-1]} "
            f"days, got {np.round(hours / 24, 3).tolist()} days"
        )
    flat = np.asarray(m.nc[m.lat][:], dtype="float64")
    flon = np.asarray(m.nc[m.lon][:], dtype="float64")
    if (len(flat), len(flon)) != cfg.grid_shape:
        raise ValueError(
            f"{what}: grid {len(flat)} x {len(flon)}, expected {cfg.grid_shape}"
        )
    if not (
        np.allclose(flat[idx.row.values], idx.lat.values, atol=1e-9)
        and np.allclose(flon[idx.col.values], idx.lon.values, atol=1e-9)
    ):
        raise ValueError(
            f"{what}: file coordinates differ from the index coordinates at the cells"
        )


def load_start_files(
    control_path,
    perturbed_path,
    cfg: Reforecast,
    start: str,
    q,
    idx: pd.DataFrame,
    shard_cells: int = SHARD_CELLS,
) -> dict:
    """Write one start date into `q` from its two files and return its load record.

    The whole start date is assembled in memory and checked first. Nothing is written
    until both files have passed every check, so a refused start date leaves the store
    as it was.
    """
    t_wall = time.time()
    check_starts([start])
    rows, cols = idx.row.values, idx.col.values
    out = np.empty((len(idx), *cfg.shape[1:]), dtype="float32")
    labels = {}
    files = (
        ("control", control_path, [0]),
        ("perturbed", perturbed_path, list(range(1, cfg.n_members))),
    )
    for what, path, members in files:
        m = _Member(path, what)
        try:
            check_member(m, cfg, start, idx)
            if m.members() != members:
                raise ValueError(
                    f"{cfg.reference_year}-{start} {what}: expected members {members}, "
                    f"got {m.members()}"
                )
            labels[what] = m.label
            for li in range(len(cfg.lead_days)):
                for yi in range(cfg.n_years):
                    values = m.field(li, yi)[:, rows, cols]  # (members, cells)
                    missing = int(np.isnan(values).sum())
                    if missing:
                        raise ValueError(
                            f"{cfg.reference_year}-{start} {what}: {missing} missing "
                            f"values at the store's cells, lead {cfg.lead_days[li]}, "
                            f"year {cfg.years[yi]}. Nothing was written"
                        )
                    out[:, yi, li, members[0] : members[-1] + 1] = values.T
                log.info(
                    f"  {start} {what}: lead {cfg.lead_days[li]} read, "
                    f"rss {mirror._rss_gb():.1f} GB"
                )
        finally:
            m.close()
    si = START_DATES.index(start)
    for c0 in range(0, len(idx), shard_cells):
        q[c0 : c0 + shard_cells, si] = out[c0 : c0 + shard_cells]
    return {
        "start": start,
        "reference_date": f"{cfg.reference_year}-{start}",
        "years": [cfg.years[0], cfg.years[-1]],
        "lead_days": [cfg.lead_days[0], cfg.lead_days[-1]],
        "members": cfg.n_members,
        "cells": len(idx),
        "complete": True,
        "system_version": cfg.system_version,
        "label": labels,
        "missing_values": 0,
        "coords_equal_index": True,
        "seconds": round(time.time() - t_wall),
        "peak_rss_gb": round(mirror._rss_gb(), 2),
        "loaded_at": mirror._now().isoformat(timespec="seconds"),
    }


def _scratch_dir() -> str | None:
    """The node's local disk on Databricks: a start date's files do not fit in /tmp there."""
    local = pathlib.Path("/local_disk0/tmp")
    return str(local) if local.is_dir() else None


# The names EWDS gives the files of a start date: data_version-5.0-expver5_control.nc
_ZIP_NAME = re.compile(
    r"data_version-(?P<version>\d+(?:\.\d+)*)-[^_/]+_(?P<kind>control|perturbed)\.nc"
)


def _unzip(
    zip_path, folder: str, label: str | None, allow_other_versions: bool = False
) -> tuple[pathlib.Path, pathlib.Path, list[str]]:
    """Extract the control and the perturbed file of GloFAS `label` ('v5.0') and say
    which is which. Also returns the names of the files of other versions in the zip.

    EWDS can answer a request for one version with the files of two: on 1 January
    2027 a request for version_5_0 came back with a v4.0 pair beside the v5.0 pair.
    Such a zip is refused unless `allow_other_versions` is set. Then the other
    version's files stay in the zip, unread.
    """
    with zipfile.ZipFile(zip_path) as z:
        names = [n for n in z.namelist() if n.endswith(".nc")]
        parsed = {n: _ZIP_NAME.fullmatch(n) for n in names}
        unknown = [n for n in names if parsed[n] is None]
        if unknown:
            raise ValueError(
                f"netCDF files in the zip with names this does not know: {unknown}. "
                f"The zip holds {z.namelist()}"
            )
        wanted = [
            n for n in names if label is None or "v" + parsed[n]["version"] == label
        ]
        others = [n for n in names if n not in wanted]
        control = [n for n in wanted if parsed[n]["kind"] == "control"]
        perturbed = [n for n in wanted if parsed[n]["kind"] == "perturbed"]
        if len(control) != 1 or len(perturbed) != 1:
            raise ValueError(
                "expected one control and one perturbed netCDF file "
                f"{'of GloFAS ' + label + ' ' if label else ''}in the zip, found "
                f"{z.namelist()}"
            )
        if others and not allow_other_versions:
            raise ValueError(
                f"the zip also holds files of another GloFAS version: {others}. Only "
                f"{label} was asked for. --allow-other-versions loads the {label} pair "
                "and leaves these in the zip, unread"
            )
        if others:
            log.warning(
                f"the zip also holds files of another GloFAS version, left unread: "
                f"{others}"
            )
        z.extract(control[0], folder)
        z.extract(perturbed[0], folder)
    return pathlib.Path(folder, control[0]), pathlib.Path(folder, perturbed[0]), others


def cmd_load(
    storage,
    cfg: Reforecast,
    starts: list[str],
    archive: bool = True,
    allow_other_versions: bool = False,
) -> None:
    """Load start dates from bronze into the store, then move their zip to the Archive
    tier. A start date that has a record is skipped.

    A zip that also holds files of another GloFAS version is refused unless
    `allow_other_versions` is set; the record then names the files left unread.
    """
    check_starts(starts)
    idx = load_index(storage)
    root = zarr.open_group(storage.zarr_store(), mode="r+")
    q = root["q"]
    if q.shape != (len(idx), *cfg.shape):
        raise RuntimeError(
            f"the store has q {q.shape}, expected {(len(idx), *cfg.shape)}"
        )
    for start in starts:
        loaded = loaded_starts(storage)
        if start in loaded:
            log.info(
                f"{start}: already loaded ({loaded[start]['loaded_at']}), skipping"
            )
            continue
        with tempfile.TemporaryDirectory(dir=_scratch_dir()) as folder:
            with storage.on_disk(cfg.bronze(start)) as zip_path:
                control, perturbed, others = _unzip(
                    zip_path, folder, cfg.file_label, allow_other_versions
                )
            # the zip is off the local disk again before the store's array is filled
            rec = load_start_files(control, perturbed, cfg, start, q, idx)
        entry = mirror._ledger_entry(mirror._jobs(storage), start)
        rec["request_id"] = entry["request_id"] if entry else None
        rec["other_version_files"] = others
        storage.write_bytes(
            f"q.zarr/_loaded/{start}.json", json.dumps(rec, indent=1).encode()
        )
        log.info(
            f"{start}: loaded in {rec['seconds']} s, peak rss {rec['peak_rss_gb']} GB"
        )
        if archive:
            # only now: the raw file is the way back if the load was wrong, and from the
            # Archive tier it takes hours to read again
            storage.archive(cfg.bronze(start))


# ---------------------------------------------------------------- fetch: EWDS -> bronze
def cmd_run(
    storage,
    cfg: Reforecast,
    starts: list[str],
    key_secret: str | None = None,
    poll_s: int = 120,
    max_queued: int = 2,
    ewds_timeout_h: float = 12.0,
    do_load: bool = True,
    archive: bool = True,
    allow_other_versions: bool = False,
    constraints: list[dict] | None = None,
    ewds=None,
) -> None:
    """One pass per start date, every step skipped when its ledger says it is done, so a
    stopped run is started again with the same start dates:

    1. loaded?    q.zarr/_loaded/<MM-DD>.json exists  -> nothing to do
    2. in bronze? the start date's zip is there       -> go to 4
    3. EWDS:      request id in bronze/_jobs.json; poll it. A failed request, an id this
                  key cannot see, or one that has been running for more than
                  ewds_timeout_h is requested again, the last after dismissing the old
                  request. Three requests per start date, then the run stops. On
                  success the zip is streamed straight into bronze.
    4. load:      zip -> q.zarr, checked in memory first, then the record is written

    Only start dates EWDS lists for the reference year are requested. The others are
    reported and left for a later run: EWDS publishes a start date some weeks after it.

    At most `max_queued` requests are kept at EWDS at a time, counted from the key's own
    list there. A request EWDS holds and the ledger does not is taken up, not made again.
    The next start date is requested before the one that came back is loaded.

    `key_secret` ('scope/name') is the Databricks secret holding the Copernicus key. It
    is required: this never runs on the team's shared key.

    `allow_other_versions` loads a zip that also holds another GloFAS version's files
    (see _unzip). Without it the run stops at such a zip, which stays in bronze.
    """
    check_starts(starts)
    if max_queued < 1:
        raise ValueError(f"max_queued must be at least 1, got {max_queued}")
    loaded = loaded_starts(storage) if do_load else {}
    todo = [s for s in starts if s not in loaded]
    for s in starts:
        if s not in todo:
            log.info(f"{s}: already loaded, skipping")
    need = [s for s in todo if not storage.size(cfg.bronze(s))]
    for s in todo:
        if s not in need:
            log.info(f"{s}: already in bronze")
    jobs = mirror._jobs(storage)
    requests_for: dict[str, dict] = {}
    pending: dict[str, dict] = {}  # requested, not yet in bronze
    waiting: list[str] = []  # not requested yet
    if need:
        if ewds is None:
            if not key_secret:
                raise OSError(
                    "the reforecast does not run on the shared Copernicus key: give the "
                    "Databricks secret that holds its own key (--key-secret scope/name)"
                )
            log.info(f"Copernicus key: Databricks secret {key_secret}")
            ewds = Ewds(ewds_key(key_secret), dataset=REFORECAST)
        if constraints is None:
            constraints = fetch_constraints(REFORECAST)
        blocks = reforecast_blocks(constraints, cfg.system_version, cfg.reference_year)
        absent = [s for s in need if s not in blocks]
        if absent:
            log.warning(
                f"EWDS does not list {len(absent)} of these start dates for "
                f"{cfg.system_version}, reference year {cfg.reference_year}: {absent}. "
                "Not requested. Run again when they are published"
            )
            need = [s for s in need if s in blocks]
            todo = [s for s in todo if s not in absent]
        for s in need:
            b = blocks[s]
            if sorted(int(y) for y in b["hyear"]) != list(cfg.years):
                raise ValueError(
                    f"{s}: EWDS holds years {min(b['hyear'])} to {max(b['hyear'])} for "
                    f"reference year {cfg.reference_year}, expected {cfg.years[0]} to "
                    f"{cfg.years[-1]}"
                )
            lacking = [
                d for d in cfg.lead_days if str(24 * d) not in b["leadtime_hour"]
            ]
            if lacking:
                raise ValueError(f"{s}: EWDS does not hold lead days {lacking}")
            requests_for[s] = reforecast_request(
                b, cfg.system_version, cfg.reference_year, s, cfg.lead_days
            )
            entry = mirror._ledger_entry(jobs, s)
            if entry:
                pending[s] = entry
            else:
                waiting.append(s)
        # requests EWDS holds for a start date that still needs one, and the ledger lacks
        for a in ewds.active():
            for s in list(waiting):
                if same_request(a["request"], requests_for[s]):
                    jobs[s] = {
                        "request_id": a["request_id"],
                        "submitted": mirror._utc(a["created"]).isoformat(
                            timespec="seconds"
                        ),
                        "attempts": 1,
                    }
                    mirror._save_jobs(storage, jobs)
                    waiting.remove(s)
                    pending[s] = jobs[s]
                    log.info(
                        f"{s}: EWDS already holds request {a['request_id']}, which the "
                        "ledger did not have. Taken up, nothing requested"
                    )
    slow: set[str] = set()
    why: dict[str, str] = {}

    def again(s: str, reason: str) -> None:
        mirror._check_attempts(jobs, s, reason)
        del pending[s]
        waiting.insert(0, s)
        why[s] = reason

    def submit(s: str) -> dict:
        reason = why.pop(s, "new")
        mirror._check_attempts(jobs, s, reason)
        prev = mirror._ledger_entry(jobs, s)
        request_id = ewds.submit(requests_for[s])
        jobs[s] = {
            "request_id": request_id,
            "submitted": mirror._now().isoformat(timespec="seconds"),
            "attempts": prev["attempts"] + 1 if prev else 1,
        }
        mirror._save_jobs(storage, jobs)
        log.info(f"{s}: EWDS request {request_id} ({reason})")
        return jobs[s]

    while todo:
        if waiting and len(pending) < max_queued:
            held = {e["request_id"] for e in pending.values()}
            others = [a for a in ewds.active() if a["request_id"] not in held]
            room = max_queued - len(pending) - len(others)
            if room <= 0:
                log.info(
                    f"not requesting yet: {len(others)} other request(s) on this key at "
                    "EWDS"
                )
            while waiting and room > 0:
                s = waiting.pop(0)
                pending[s] = submit(s)
                room -= 1
        progressed = False
        for s in list(todo):
            if s in waiting:
                continue
            if s in pending:
                e = pending[s]
                job = ewds.job(e["request_id"])
                if job is None:
                    if any(a["request_id"] == e["request_id"] for a in ewds.active()):
                        log.warning(
                            f"{s}: request {e['request_id']} could not be looked up but "
                            "is still in the key's list at EWDS, polling again"
                        )
                        continue
                    again(
                        s,
                        f"request {e['request_id']} in the ledger is not visible to this key",
                    )
                    progressed = True
                    continue
                status = job.get("status")
                running_h = (
                    (mirror._now() - mirror._utc(job["started"])).total_seconds() / 3600
                    if status == "running" and job.get("started")
                    else 0.0
                )
                queued_h = (
                    (mirror._now() - mirror._utc(e["submitted"])).total_seconds() / 3600
                    if e.get("submitted")
                    else 0.0
                )
                if status == "successful":
                    n = mirror._stream_to_bronze(
                        storage,
                        None,
                        s,
                        ewds.result_href(e["request_id"]),
                        name=cfg.bronze(s),
                    )
                    log.info(
                        f"{s}: {n / 1e9:.2f} GB streamed to bronze at "
                        f"{mirror._now():%H:%MZ}"
                    )
                    del pending[s]
                    progressed = True
                    break  # back to the top: request the next one before loading this
                elif status in mirror._DEAD:
                    again(
                        s,
                        f"request {e['request_id']} {status}: "
                        f"{str(job.get('metadata', ''))[:300]}",
                    )
                    progressed = True
                    continue
                elif running_h > ewds_timeout_h:
                    ewds.dismiss(e["request_id"])
                    again(
                        s,
                        f"request {e['request_id']} has been running for "
                        f"{running_h:.1f} h, dismissed",
                    )
                    progressed = True
                    continue
                else:
                    if queued_h > ewds_timeout_h and e["request_id"] not in slow:
                        slow.add(e["request_id"])
                        log.warning(
                            f"{s}: request {e['request_id']} is {status} "
                            f"{queued_h:.1f} h after it was made. Left where it is"
                        )
                    continue
            if s not in pending and storage.size(cfg.bronze(s)):
                if do_load:
                    cmd_load(
                        storage,
                        cfg,
                        [s],
                        archive=archive,
                        allow_other_versions=allow_other_versions,
                    )
                todo.remove(s)
                progressed = True
        if todo and not progressed:
            log.info(
                f"{sorted(pending)} at EWDS, {len(waiting)} more to request, at "
                f"{mirror._now():%H:%MZ}"
            )
            time.sleep(poll_s)


def cmd_status(storage, cfg: Reforecast, starts: list[str]) -> None:
    """Per start date: the EWDS request, the zip in bronze and the load record."""
    jobs, loaded = mirror._jobs(storage), loaded_starts(storage)
    sizes = storage.list_sizes("bronze")
    lines = [
        f"{'start':>5} {'ewds request':38} {'att':>3} {'bronze GB':>9} "
        f"{'loaded at':26} {'load s':>6} {'peak GB':>7}"
    ]
    for s in starts:
        e = mirror._ledger_entry(jobs, s) or {}
        size = sizes.get(cfg.bronze(s).rsplit("/", 1)[1])
        rec = loaded.get(s, {})
        lines.append(
            f"{s:>5} {e.get('request_id', '-'):38} {e.get('attempts', 0):>3} "
            f"{(size or 0) / 1e9:>9.2f} {rec.get('loaded_at', '-'):26} "
            f"{rec.get('seconds', '-')!s:>6} {rec.get('peak_rss_gb', '-')!s:>7}"
        )
    log.info(
        f"GloFAS {cfg.name} reforecast, reference year {cfg.reference_year}, in "
        f"{storage.description}: {len(loaded)} of {len(START_DATES)} start dates loaded\n"
        + "\n".join(lines)
    )


# ---------------------------------------------------------------- command line
def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Mirror the GloFAS reforecast from EWDS as one Zarr store."
    )
    common = argparse.ArgumentParser(add_help=False)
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
        "--reference-year",
        type=int,
        default=REFERENCE_YEAR,
        help="The year the reforecasts were produced in; they cover the 20 years "
        f"before it (default {REFERENCE_YEAR})",
    )
    common.add_argument(
        "--log-level",
        choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
        default="INFO",
    )
    span = argparse.ArgumentParser(add_help=False)
    span.add_argument(
        "--first", default=START_DATES[0], metavar="MM-DD", help="First start date"
    )
    span.add_argument(
        "--last",
        default=START_DATES[-1],
        metavar="MM-DD",
        help="Last start date, included",
    )
    other = argparse.ArgumentParser(add_help=False)
    other.add_argument(
        "--allow-other-versions",
        nargs="?",
        const=True,
        default=False,
        type=mirror._flag,
        help="Load a zip that also holds files of another GloFAS version: the wanted "
        "version's pair is loaded, the others stay in the zip unread and are named in "
        "the record. Without this such a zip is refused",
    )
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser(
        "static",
        parents=[common],
        help="the reanalysis mirror's cells -> cells.parquet",
    )
    sub.add_parser(
        "init", parents=[common], help="create the empty store; no-op if present"
    )
    run = sub.add_parser(
        "run",
        parents=[common, span, other],
        help="the pipeline: request, stream to bronze, load, record; rerun to resume",
    )
    run.add_argument(
        "--key-secret",
        required=True,
        metavar="SCOPE/NAME",
        help="Databricks secret holding the Copernicus key to use. Required: the "
        "reforecast never runs on the shared team key",
    )
    run.add_argument(
        "--poll", type=int, default=120, help="seconds between EWDS status polls"
    )
    run.add_argument(
        "--max-queued", type=int, default=2, help="requests kept at EWDS at a time"
    )
    run.add_argument(
        "--ewds-timeout-h",
        type=float,
        default=12.0,
        help="dismiss a request that has been running for longer than this and make "
        "it again; one still waiting in the queue is reported and left alone",
    )
    sub.add_parser(
        "load", parents=[common, span, other], help="bronze -> store, for a rebuild"
    )
    sub.add_parser(
        "status",
        parents=[common, span],
        help="per start date: EWDS request, zip in bronze, load record",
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
    logging.getLogger("azure").setLevel(logging.WARNING)
    logging.getLogger("py4j").setLevel(logging.WARNING)
    cfg = Reforecast(reference_year=a.reference_year)
    if a.mode == "local":
        storage = LocalStorage(a.local_dir, cfg.prefix)
    else:
        storage = AzureStorage(a.mode, cfg.prefix)
    starts = []
    if hasattr(a, "first"):
        check_starts([a.first, a.last])
        i, j = START_DATES.index(a.first), START_DATES.index(a.last)
        if i > j:
            raise ValueError(f"--first {a.first} is after --last {a.last}")
        starts = START_DATES[i : j + 1]
    if a.cmd == "static":
        cmd_static(storage, cfg)
    elif a.cmd == "init":
        cmd_init(storage, cfg)
    elif a.cmd == "run":
        if not a.key_secret:
            raise OSError(
                "--key-secret is empty: the reforecast does not run on the shared "
                "Copernicus key"
            )
        cmd_run(
            storage,
            cfg,
            starts,
            key_secret=a.key_secret,
            poll_s=a.poll,
            max_queued=a.max_queued,
            ewds_timeout_h=a.ewds_timeout_h,
            allow_other_versions=a.allow_other_versions,
        )
    elif a.cmd == "load":
        cmd_load(storage, cfg, starts, allow_other_versions=a.allow_other_versions)
    elif a.cmd == "status":
        cmd_status(storage, cfg, starts)
    return 0
