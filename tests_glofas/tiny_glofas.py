"""A GloFAS small enough to build in a test: a 6 x 8 grid and three years.

Everything the mirror does to the real 3000 x 7200 grid it does here to this
one, on local disk, with files written the way EWDS and ECMWF write theirs.
"""

import dataclasses

import netCDF4
import numpy as np
import pandas as pd

from src.glofas import mirror

N_ROWS, N_COLS = 6, 8
LAT = 89.975 - 0.05 * np.arange(N_ROWS)  # north to south, like the real grid
LON = -179.975 + 0.05 * np.arange(N_COLS)

# Drain-direction codes, 0 = sea. Row 2 is all sea, so some latitude rows hold
# no land, as on the real grid. The codes are the PCRaster keypad: 8 north,
# 2 south, 6 east, 4 west, 5 a pit.
LDD = np.array(
    [
        [0, 2, 2, 0, 0, 0, 0, 0],
        [0, 6, 5, 4, 0, 0, 0, 0],
        [0, 0, 0, 0, 0, 0, 0, 0],
        [0, 0, 0, 0, 6, 6, 2, 0],
        [0, 0, 0, 0, 0, 0, 5, 0],
        [0, 0, 0, 0, 0, 0, 8, 0],
    ],
    dtype="int16",
)
LAND = LDD > 0
# Upstream area in m2, NaN on sea: any finite value will do
AREA = np.where(LAND, 1e8 * (1 + np.arange(N_ROWS * N_COLS).reshape(LDD.shape)), np.nan)

TEST_VERSION = dataclasses.replace(
    mirror.VERSIONS["v5"],
    name="vtest",
    static_url="http://static.invalid/",
    time_start=pd.Timestamp("2000-01-02"),
    time_end=pd.Timestamp("2003-01-01"),
    grid_shape=(N_ROWS, N_COLS),
    other=None,  # one version alone; test_version_check.py builds a pair
)


def write_static(storage, version=TEST_VERSION, area=AREA, ldd=LDD):
    """Put the two static maps in storage, so `static` finds them and downloads nothing."""
    for name, values, dtype in (
        (version.uparea_file, area, "f8"),
        (version.ldd_file, ldd, "i2"),
    ):
        path = storage._path(f"static/{name}")
        path.parent.mkdir(parents=True, exist_ok=True)
        with netCDF4.Dataset(path, "w") as nc:
            nc.createDimension("lat", N_ROWS)
            nc.createDimension("lon", N_COLS)
            nc.createVariable("lat", "f8", ("lat",))[:] = LAT
            nc.createVariable("lon", "f8", ("lon",))[:] = LON
            fill = np.nan if dtype == "f8" else 0
            nc.createVariable("Band1", dtype, ("lat", "lon"), fill_value=fill)[
                :
            ] = values


def year_stamps(year, n_days=None):
    """The stamps EWDS puts on a year's file: 2 January to 1 January of the next year."""
    stamps = pd.date_range(f"{year}-01-02", f"{year + 1}-01-01", freq="D")
    return stamps if n_days is None else stamps[:n_days]


def year_values(stamps, land=LAND):
    """Discharge that is different for every cell and day, NaN on sea."""
    days = (stamps - mirror.EPOCH).days.values.astype("float32")
    cell = np.arange(N_ROWS * N_COLS, dtype="float32").reshape(N_ROWS, N_COLS)
    values = days[:, None, None] + cell[None] / 100
    return np.where(land[None], values, np.nan).astype("float32")


def write_year_file(path, stamps, values=None, lat=LAT, lon=LON, label=None):
    """A yearly file with the names and encoding of the EWDS netCDF.

    `label` is the GloFAS version EWDS writes on the variable (GRIB_configuration).
    """
    values = year_values(stamps) if values is None else values
    path.parent.mkdir(parents=True, exist_ok=True)
    with netCDF4.Dataset(path, "w") as nc:
        nc.createDimension("valid_time", len(stamps))
        nc.createDimension("latitude", len(lat))
        nc.createDimension("longitude", len(lon))
        t = nc.createVariable("valid_time", "i8", ("valid_time",))
        t.units = "seconds since 1970-01-01"
        t.calendar = "proleptic_gregorian"
        t[:] = (stamps - pd.Timestamp("1970-01-01")).total_seconds().astype("int64")
        nc.createVariable("latitude", "f8", ("latitude",))[:] = lat
        nc.createVariable("longitude", "f8", ("longitude",))[:] = lon
        q = nc.createVariable(
            "avg_dis",
            "f4",
            ("valid_time", "latitude", "longitude"),
            fill_value=np.nan,
        )
        q[:] = values
        if label is not None:
            q.GRIB_configuration = label
    return path


def put_bronze(storage, year, **kwargs):
    stamps = kwargs.pop("stamps", year_stamps(year))
    write_year_file(storage._path(TEST_VERSION.bronze(year)), stamps, **kwargs)
    return stamps
