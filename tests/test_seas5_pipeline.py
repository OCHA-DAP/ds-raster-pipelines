from datetime import datetime, timezone
from unittest.mock import call, patch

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
    return ds.squeeze([d for d in ("time", "forecastMonth") if ds.sizes[d] == 1])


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


@pytest.fixture
def t2m_pipeline(tmp_path, monkeypatch):
    return make_pipeline(tmp_path, monkeypatch, config_name="seas5_t2m")


def test_precip_filenames_are_unchanged(precip_pipeline):
    # Existing blobs and the downstream raster stats job depend on these names
    assert precip_pipeline._generate_raw_filename(2020) == "tprate_2020.grib"
    assert (
        precip_pipeline._generate_raw_filename(2026, issued_month=11, fc_month=12)
        == "T8L1101000012______1.grib"
    )
    assert (
        precip_pipeline._generate_processed_filename("2020-06-01", 3)
        == "precip_em_i2020-06-01_lt3.tif"
    )


def test_t2m_always_comes_from_mars(t2m_pipeline):
    # There is no real-time delivery for temperature, so recent years must not
    # be routed to the delivery bucket the way precipitation is
    assert t2m_pipeline._source(2023) == "mars"
    assert t2m_pipeline._source(2026) == "mars"
    assert t2m_pipeline._generate_raw_filename(2026) == "t2m_2026.grib"
    assert (
        t2m_pipeline._generate_processed_filename("2026-01-01", 0)
        == "t2m_em_i2026-01-01_lt0.tif"
    )


def test_precip_source_switches_to_delivery_in_2024(precip_pipeline):
    assert precip_pipeline._source(2023) == "mars"
    assert precip_pipeline._source(2024) == "aws"


def test_t2m_is_converted_to_celsius_and_kept_apart_from_precip(t2m_pipeline):
    # Members hold 273.15 K, 274.15 K and 275.15 K: ensemble mean 1 degC
    ds = mars_dataset("t2m", 273.15, ["2020-01-01", "2020-02-01"], [1, 2])
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        t2m_pipeline.process_data("t2m_2020.grib", 2020)

    written = sorted(p.name for p in t2m_pipeline.local_processed_dir.glob("*.tif"))
    assert written == [
        "t2m_em_i2020-01-01_lt0.tif",
        "t2m_em_i2020-01-01_lt1.tif",
        "t2m_em_i2020-02-01_lt0.tif",
        "t2m_em_i2020-02-01_lt1.tif",
    ]
    da = rxr.open_rasterio(
        t2m_pipeline.local_processed_dir / "t2m_em_i2020-02-01_lt1.tif"
    )
    assert da.attrs["units"] == "degC"
    assert da.dtype == np.float32
    np.testing.assert_allclose(da.values, 1.0, atol=1e-3)
    # Must not land under the prefix that readers of the precipitation COGs list
    assert not str(t2m_pipeline.processed_path).startswith("seas5/")
    assert not str(t2m_pipeline.raw_path).startswith("seas5/")


def test_unknown_variable_is_rejected(tmp_path, monkeypatch):
    variable = dict(load_pipeline_config("seas5")["variable"], name="wind")
    with pytest.raises(ValueError, match="No unit conversion defined"):
        make_pipeline(tmp_path, monkeypatch, variable=variable)


@patch("src.pipelines.seas5_pipeline.SEAS5Pipeline.process_data")
@patch("src.pipelines.seas5_pipeline.SEAS5Pipeline.get_raw_data")
def test_t2m_run_requests_only_released_forecast_months(
    mock_get_raw_data, mock_process_data, t2m_pipeline
):
    t2m_pipeline.start_year, t2m_pipeline.end_year = 2025, 2026
    now = datetime(2026, 12, 1, 20, tzinfo=timezone.utc)
    with patch.object(t2m_pipeline, "_now", return_value=now):
        t2m_pipeline.run_pipeline()

    # 2025 is fully released: one request for the whole year.
    # 2026: issues up to April are complete, then one fewer forecast month per
    # issue, and nothing yet for November or December.
    assert mock_get_raw_data.call_args_list == [
        call(year=2025),
        call(year=2026, issued_month=1, fc_months=[1, 2, 3, 4, 5, 6, 7]),
        call(year=2026, issued_month=2, fc_months=[1, 2, 3, 4, 5, 6, 7]),
        call(year=2026, issued_month=3, fc_months=[1, 2, 3, 4, 5, 6, 7]),
        call(year=2026, issued_month=4, fc_months=[1, 2, 3, 4, 5, 6, 7]),
        call(year=2026, issued_month=5, fc_months=[1, 2, 3, 4, 5, 6]),
        call(year=2026, issued_month=6, fc_months=[1, 2, 3, 4, 5]),
        call(year=2026, issued_month=7, fc_months=[1, 2, 3, 4]),
        call(year=2026, issued_month=8, fc_months=[1, 2, 3]),
        call(year=2026, issued_month=9, fc_months=[1, 2]),
        call(year=2026, issued_month=10, fc_months=[1]),
    ]
    assert mock_process_data.call_count == 11


def test_partial_mars_request_is_named_and_built_from_its_forecast_months(
    t2m_pipeline,
):
    assert (
        t2m_pipeline._generate_raw_filename(2026, issued_month=6, fc_months=[1, 2, 3])
        == "t2m_2026-06_fc1-3.grib"
    )
    with patch.object(t2m_pipeline, "server") as mock_server:
        t2m_pipeline.query_api(2026, issued_month=6, fc_months=[1, 2, 3])
    request, target = mock_server.execute.call_args.args
    assert request["date"] == "2026-06-01"
    assert request["fcmonth"] == "1/2/3"
    assert request["param"] == "167.128"
    assert target.name == "t2m_2026-06_fc1-3.grib"


def test_full_year_precip_mars_request_is_unchanged(precip_pipeline):
    with patch.object(precip_pipeline, "server") as mock_server:
        precip_pipeline.query_api(2016)
    request, target = mock_server.execute.call_args.args
    assert request["date"] == "/".join(f"2016-{m:02}-01" for m in range(1, 13))
    assert request["fcmonth"] == "1/2/3/4/5/6/7"
    assert request["param"] == "228.172"
    assert request["number"] == "/".join(str(i) for i in range(25))
    assert target.name == "tprate_2016.grib"


@pytest.mark.parametrize("flag", ["is_update", "backfill"])
def test_t2m_rejects_update_and_backfill(t2m_pipeline, flag):
    # The archive never holds the latest forecast, so these modes cannot work
    setattr(t2m_pipeline, flag, True)
    with pytest.raises(ValueError, match="only retrieved from the MARS archive"):
        t2m_pipeline.run_pipeline()


def test_t2m_requires_a_year_range(t2m_pipeline):
    t2m_pipeline.start_year = None
    with pytest.raises(ValueError, match="--start-year and --end-year"):
        t2m_pipeline.run_pipeline()


def test_process_mars_file_with_single_issue_and_several_forecast_months(
    t2m_pipeline,
):
    # The shape of every partial request for a recent issue
    ds = mars_dataset("t2m", 273.15, ["2026-06-01"], [1, 2, 3])
    assert "time" not in ds.dims and "forecastMonth" in ds.dims

    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        t2m_pipeline.process_data("t2m_2026-06_fc1-3.grib", 2026)

    written = sorted(p.name for p in t2m_pipeline.local_processed_dir.glob("*.tif"))
    assert written == [
        "t2m_em_i2026-06-01_lt0.tif",
        "t2m_em_i2026-06-01_lt1.tif",
        "t2m_em_i2026-06-01_lt2.tif",
    ]


def test_single_issue_mars_request_without_forecast_months_raises(precip_pipeline):
    # e.g. a precipitation --backfill that finds a gap before the delivery started
    with pytest.raises(ValueError, match="needs the list of forecast months"):
        precip_pipeline._generate_raw_filename(2020, issued_month=3, fc_month=4)
