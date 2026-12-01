from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest
import rioxarray as rxr
import xarray as xr

from src.config.settings import load_pipeline_config
from src.pipelines.seas5_pipeline import SEAS5Pipeline

# 1 mm/day expressed as a precipitation rate in m/s, the unit MARS delivers
ONE_MM_PER_DAY = 1 / (1000 * 3600 * 24)


def make_pipeline(tmp_path, monkeypatch, config_name="seas5", **overrides):
    """Builds a local-mode pipeline from the real config, writing to tmp_path."""
    monkeypatch.setenv("ECMWF_API_KEY", "dummy-key")
    monkeypatch.setenv("ECMWF_API_URL", "https://dummy-url")
    monkeypatch.setenv("ECMWF_API_EMAIL", "dummy@email")
    settings = load_pipeline_config(config_name)
    settings.update(
        {
            "mode": "local",
            "is_update": False,
            "backfill": False,
            "start_year": 2020,
            "end_year": 2020,
            "log_level": "INFO",
            "use_cache": False,
        }
    )
    settings.update(overrides)
    pipeline = SEAS5Pipeline(**settings)
    pipeline.local_raw_dir = tmp_path / "raw"
    pipeline.local_processed_dir = tmp_path / "processed"
    pipeline.local_raw_dir.mkdir()
    pipeline.local_processed_dir.mkdir()
    return pipeline


def mars_dataset(var_name, value, issued_dates, forecast_months, n_members=3):
    """
    A synthetic stand-in for a MARS monthly-means GRIB as cfgrib opens it with
    `time_dims=("time", "forecastMonth")`. Member `i` holds `value + i`, so the
    ensemble mean is `value + (n_members - 1) / 2`.
    """
    lat = np.array([0.4, 0.0, -0.4])
    lon = np.array([10.0, 10.4, 10.8, 11.2])
    shape = (n_members, len(issued_dates), len(forecast_months), lat.size, lon.size)
    data = np.full(shape, value, dtype="float32")
    data += np.arange(n_members, dtype="float32").reshape(-1, 1, 1, 1, 1)
    ds = xr.Dataset(
        {
            var_name: (
                ("number", "time", "forecastMonth", "latitude", "longitude"),
                data,
            )
        },
        coords={
            "number": np.arange(n_members),
            "time": pd.to_datetime(issued_dates),
            "forecastMonth": forecast_months,
            "latitude": lat,
            "longitude": lon,
        },
    )
    # cfgrib returns a requested-but-single coordinate as a scalar, not a dimension
    return ds.squeeze(["time", "forecastMonth"]) if 1 in shape[1:3] else ds


@pytest.fixture
def precip_pipeline(tmp_path, monkeypatch):
    return make_pipeline(tmp_path, monkeypatch)


def test_process_mars_file_with_several_issue_dates(precip_pipeline):
    ds = mars_dataset(
        "tprate", ONE_MM_PER_DAY, ["2020-01-01", "2020-12-01"], [1, 2, 7], n_members=1
    )
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        precip_pipeline.process_data("tprate_2020.grib", 2020)

    written = sorted(p.name for p in precip_pipeline.local_processed_dir.glob("*.tif"))
    assert written == [
        "precip_em_i2020-01-01_lt0.tif",
        "precip_em_i2020-01-01_lt1.tif",
        "precip_em_i2020-01-01_lt6.tif",
        "precip_em_i2020-12-01_lt0.tif",
        "precip_em_i2020-12-01_lt1.tif",
        "precip_em_i2020-12-01_lt6.tif",
    ]

    # December issue, forecast month 7 is valid in June of the following year
    da = rxr.open_rasterio(
        precip_pipeline.local_processed_dir / "precip_em_i2020-12-01_lt6.tif"
    )
    assert (da.attrs["year_issued"], da.attrs["month_issued"]) == (2020, 12)
    assert (da.attrs["year_valid"], da.attrs["month_valid"]) == (2021, 6)
    assert da.attrs["leadtime"] == 6
    assert da.attrs["units"] == "mm/day"
    np.testing.assert_allclose(da.values, 1.0, rtol=1e-5)


def test_process_mars_file_with_single_issue_and_forecast_month(precip_pipeline):
    ds = mars_dataset("tprate", ONE_MM_PER_DAY, ["2020-03-01"], [2], n_members=1)
    assert "time" not in ds.dims and "forecastMonth" not in ds.dims

    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        precip_pipeline.process_data("tprate_2020.grib", 2020)

    written = [p.name for p in precip_pipeline.local_processed_dir.glob("*.tif")]
    assert written == ["precip_em_i2020-03-01_lt1.tif"]


def test_process_mars_file_from_wrong_year_raises(precip_pipeline):
    ds = mars_dataset("tprate", ONE_MM_PER_DAY, ["2019-01-01", "2019-02-01"], [1, 2])
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        with pytest.raises(ValueError, match="Year mismatch"):
            precip_pipeline.process_data("tprate_2020.grib", 2020)
    assert list(precip_pipeline.local_processed_dir.glob("*.tif")) == []
