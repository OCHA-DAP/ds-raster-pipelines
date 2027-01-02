"""A reforecast small enough to build in a test, on the grid of tiny_glofas.py.

Three years, two lead times, a control run and two perturbed members. The files
are written the way EWDS writes its own: two netCDF files in a deflated zip.
"""

import datetime as dt
import zipfile

import netCDF4
import numpy as np
from tiny_glofas import LAND, LAT, LON, N_COLS, N_ROWS

from src.glofas.reforecast import Reforecast

CFG = Reforecast(
    name="vtest",  # beside the reanalysis of tiny_glofas.TEST_VERSION
    reference_year=2010,
    n_years=3,
    lead_days=(1, 2),
    n_perturbed=2,
    min_uparea_km2=1500.0,  # some of the test grid's land cells, not all
    grid_shape=(N_ROWS, N_COLS),
)
START = "08-01"


def value(member, lead_day, year, row, col):
    """Discharge that is different for every member, lead, year and cell."""
    return (
        member * 1000 + lead_day * 100 + (year - 2000) * 10 + (row * N_COLS + col) / 100
    )


def member_values(cfg, members, land=LAND):
    """(member, lead, year, row, column), NaN on sea."""
    m = np.array(members)[:, None, None, None, None]
    lead = np.array(cfg.lead_days)[None, :, None, None, None]
    y = np.array(cfg.years)[None, None, :, None, None]
    r = np.arange(N_ROWS)[None, None, None, :, None]
    c = np.arange(N_COLS)[None, None, None, None, :]
    return np.where(land, value(m, lead, y, r, c), np.nan).astype("float32")


def write_member(
    path,
    cfg,
    start,
    kind,
    values=None,
    label="v5.0",
    order=("number", "forecast_period", "forecast_reference_time"),
    lead_hours=None,
    years=None,
    lat=LAT,
    lon=LON,
):
    """One of the two files of a start date, as EWDS writes it.

    The control file has no member dimension: its member number, 0, is a single value.
    """
    members = [0] if kind == "control" else list(range(1, cfg.n_members))
    values = member_values(cfg, members) if values is None else values
    lead_hours = [24 * d for d in cfg.lead_days] if lead_hours is None else lead_hours
    years = cfg.years if years is None else years
    month, day = int(start[:2]), int(start[3:])
    starts = [
        int((dt.datetime(y, month, day) - dt.datetime(1970, 1, 1)).total_seconds())
        for y in years
    ]
    path.parent.mkdir(parents=True, exist_ok=True)
    with netCDF4.Dataset(path, "w") as nc:
        nc.createDimension("forecast_period", len(lead_hours))
        nc.createDimension("forecast_reference_time", len(starts))
        nc.createDimension("latitude", len(lat))
        nc.createDimension("longitude", len(lon))
        p = nc.createVariable("forecast_period", "f8", ("forecast_period",))
        p.units = "hours"
        p[:] = lead_hours
        t = nc.createVariable(
            "forecast_reference_time", "i8", ("forecast_reference_time",)
        )
        t.units = "seconds since 1970-01-01"
        t.calendar = "proleptic_gregorian"
        t[:] = starts
        nc.createVariable("latitude", "f8", ("latitude",))[:] = lat
        nc.createVariable("longitude", "f8", ("longitude",))[:] = lon
        if kind == "control":
            nc.createVariable("number", "i8", ())[...] = 0
            dims = ("forecast_period", "forecast_reference_time")
            data = values[0]
        else:
            nc.createDimension("number", len(members))
            nc.createVariable("number", "i8", ("number",))[:] = members
            dims = tuple(order)
            # values are (number, period, start): put them in the file's order
            natural = ("number", "forecast_period", "forecast_reference_time")
            data = np.transpose(values, [natural.index(d) for d in dims] + [3, 4])
        q = nc.createVariable(
            "avg_dis", "f4", dims + ("latitude", "longitude"), fill_value=np.nan
        )
        q[:] = data
        if label is not None:
            q.GRIB_configuration = label
    return path


# The v4.0 pair EWDS put beside the v5.0 pair on 1 January 2027, in a zip of a request
# that named version 5 only.
V4_PAIR = (
    ("data_version-4.0-operational_control.nc", "control"),
    ("data_version-4.0-operational_perturbed.nc", "perturbed"),
)


def make_zip(path, folder, cfg=CFG, start=START, control=None, perturbed=None, also=()):
    """The zip EWDS serves for a start date. `control` and `perturbed` are keyword
    arguments for write_member, to make one of the two files wrong. `also` is more
    files to put in the zip, as (file name, kind) pairs. Their values are 5000 above
    the real ones, so a store loaded from the wrong file shows it."""
    names = {
        "control": "data_version-5.0-expver5_control.nc",
        "perturbed": "data_version-5.0-expver5_perturbed.nc",
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for kind, kwargs in (("control", control), ("perturbed", perturbed)):
            if kwargs is False:
                continue  # leave this file out of the zip
            f = write_member(folder / names[kind], cfg, start, kind, **(kwargs or {}))
            z.write(f, names[kind])
        for name, kind in also:
            members = [0] if kind == "control" else list(range(1, cfg.n_members))
            f = write_member(
                folder / name,
                cfg,
                start,
                kind,
                values=member_values(cfg, members) + 5000,
                label="v4.0" if "version-4.0" in name else "v5.0",
            )
            z.write(f, name)
    return path


def put_bronze(storage, tmp_path, cfg=CFG, start=START, **kwargs):
    return make_zip(
        storage._path(cfg.bronze(start)),
        tmp_path / f"files_{start}",
        cfg,
        start,
        **kwargs,
    )


def block(cfg, start, lead_hours=("24", "48", "72")):
    """What EWDS's constraints say about one start date."""
    month, day = start.split("-")
    return {
        "system_version": [cfg.system_version],
        "variable": ["average_river_discharge_in_the_last_24_hours"],
        "timespan": ["time_mean"],
        "product_type": ["control_reforecast", "ensemble_perturbed_reforecast"],
        "year": [str(cfg.reference_year)],
        "month": [month],
        "day": [day],
        "hyear": [str(y) for y in cfg.years],
        "hmonth": [month],
        "hday": [day],
        "leadtime_hour": list(lead_hours),
    }
