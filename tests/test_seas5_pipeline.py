import io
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
    if pipeline.member_store is not None:
        pipeline.member_store.local_root = tmp_path / "members.zarr"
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
        precip_pipeline._old_delivery_filename(issued_month=11, fc_month=12)
        == "T8L1101000012______1.grib"
    )
    assert (
        precip_pipeline._generate_processed_filename("2020-06-01", 3)
        == "precip_em_i2020-06-01_lt3.tif"
    )


def test_delivery_filenames_carry_the_issue_valid_and_forecast_month(precip_pipeline):
    # `fc_month` is the valid month: December is forecast month 1 of a
    # December issue, and June of the next year is forecast month 7
    assert (
        precip_pipeline._generate_raw_filename(2026, issued_month=12, fc_month=12)
        == "uno_t9_ifs-seas_od_msmm_fcmean_20261201T000000Z_202612_M01.grib"
    )
    assert (
        precip_pipeline._generate_raw_filename(2026, issued_month=12, fc_month=6)
        == "uno_t9_ifs-seas_od_msmm_fcmean_20261201T000000Z_202706_M07.grib"
    )


NEW_DELIVERY_FILE = "uno_t9_ifs-seas_od_msmm_fcmean_20261201T000000Z_202612_M01"
OLD_DELIVERY_FILE = "T8L1201000012______1"


class FakeDelivery:
    """Stands in for the delivery bucket, holding the files named in `names`."""

    def __init__(self, names):
        self.paths = {f"s3://bucket/ecmwf/{name}" for name in names}

    def exists(self, path):
        return path in self.paths

    def open(self, path):
        if path not in self.paths:
            raise FileNotFoundError(path)
        return io.BytesIO(path.encode())


@pytest.mark.parametrize(
    "in_bucket, expected",
    [
        ([NEW_DELIVERY_FILE, OLD_DELIVERY_FILE], NEW_DELIVERY_FILE),
        ([OLD_DELIVERY_FILE], OLD_DELIVERY_FILE),
    ],
)
def test_delivery_query_reads_the_new_file_and_the_old_one_only_without_it(
    precip_pipeline, in_bucket, expected
):
    precip_pipeline.aws_bucket_name = "bucket"
    with patch(
        "src.pipelines.seas5_pipeline.fsspec.filesystem",
        return_value=FakeDelivery(in_bucket),
    ):
        filename = precip_pipeline.query_api(2026, issued_month=12, fc_month=12)

    assert filename == f"{expected}.grib"
    assert (precip_pipeline.local_raw_dir / filename).read_bytes() == (
        f"s3://bucket/ecmwf/{expected}".encode()
    )


def test_delivery_query_without_either_file_raises(precip_pipeline):
    precip_pipeline.aws_bucket_name = "bucket"
    with patch(
        "src.pipelines.seas5_pipeline.fsspec.filesystem",
        return_value=FakeDelivery([]),
    ):
        with pytest.raises(FileNotFoundError, match="Neither"):
            precip_pipeline.query_api(2026, issued_month=12, fc_month=12)


def delivery_dataset(values, issued, valid_time, n_members=3):
    """
    A synthetic stand-in for one real-time delivery file as cfgrib opens it with
    `filter_by_keys={"dataType": "fcmean"}`: one issue and forecast month, so
    `time` and `valid_time` are scalars. `values` maps each GRIB variable to a
    value, and member `i` holds `value + i`.
    """
    lat = np.array([0.4, 0.0, -0.4])
    lon = np.array([10.0, 10.4, 10.8, 11.2])
    members = np.arange(n_members, dtype="float32").reshape(-1, 1, 1)
    return xr.Dataset(
        {
            name: (
                ("number", "latitude", "longitude"),
                np.full((n_members, lat.size, lon.size), value, dtype="float32")
                + members,
            )
            for name, value in values.items()
        },
        coords={
            "number": np.arange(n_members),
            "latitude": lat,
            "longitude": lon,
            "time": pd.Timestamp(issued),
            "valid_time": pd.Timestamp(valid_time),
        },
    )


def test_delivery_file_with_temperature_too_gives_a_precipitation_cog(
    precip_pipeline,
):
    # ECMWF's new delivery files hold 2 m temperature as well as precipitation
    ds = delivery_dataset(
        {"tprate": ONE_MM_PER_DAY, "t2m": 280.0},
        issued="2026-12-01",
        valid_time="2027-01-01",
        n_members=1,
    )
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        precip_pipeline.process_data(f"{NEW_DELIVERY_FILE}.grib", 2026)

    written = [p.name for p in precip_pipeline.local_processed_dir.glob("*.tif")]
    assert written == ["precip_em_i2026-12-01_lt0.tif"]
    da = rxr.open_rasterio(precip_pipeline.local_processed_dir / written[0])
    assert da.sizes["band"] == 1
    np.testing.assert_allclose(da.values, 1.0, rtol=1e-5)


def test_delivery_file_without_precipitation_raises(precip_pipeline):
    ds = delivery_dataset(
        {"t2m": 280.0}, issued="2026-12-01", valid_time="2027-01-01"
    )
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        with pytest.raises(ValueError, match="has no 'tprate'"):
            precip_pipeline.process_data(f"{NEW_DELIVERY_FILE}.grib", 2026)
    assert list(precip_pipeline.local_processed_dir.glob("*.tif")) == []


def test_last_years_old_delivery_file_is_refused(precip_pipeline):
    # The old names have no year. If a new file is late once ECMWF has stopped
    # the old ones, the fallback finds last year's file for that month, and the
    # year check must stop it being written as this year's issue
    precip_pipeline.aws_bucket_name = "bucket"
    last_years = delivery_dataset(
        {"tprate": ONE_MM_PER_DAY}, issued="2025-12-01", valid_time="2026-01-01"
    )
    with patch(
        "src.pipelines.seas5_pipeline.fsspec.filesystem",
        return_value=FakeDelivery([OLD_DELIVERY_FILE]),
    ), patch(
        "src.pipelines.seas5_pipeline.xr.open_dataset", return_value=last_years
    ):
        filename = precip_pipeline.query_api(2026, issued_month=12, fc_month=12)
        with pytest.raises(ValueError, match="Year mismatch"):
            precip_pipeline.process_data(filename, 2026)
    assert list(precip_pipeline.local_processed_dir.glob("*.tif")) == []


def test_t2m_source_switches_to_delivery_in_2027(t2m_pipeline):
    # The delivery holds temperature from the January 2027 issue. Earlier
    # issues, December 2026 included, stay with MARS: one source per issue
    assert t2m_pipeline._source(2023) == "mars"
    assert t2m_pipeline._source(2026) == "mars"
    assert t2m_pipeline._source(2027) == "aws"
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


@patch("src.pipelines.seas5_pipeline.SEAS5Pipeline.process_data")
@patch("src.pipelines.seas5_pipeline.SEAS5Pipeline.get_raw_data")
def test_t2m_update_reads_this_months_issue_from_the_delivery(
    mock_get_raw_data, mock_process_data, t2m_pipeline
):
    t2m_pipeline.is_update = True
    t2m_pipeline.start_year = t2m_pipeline.end_year = None
    mock_get_raw_data.side_effect = lambda **kwargs: f"file_{kwargs['fc_month']}.grib"
    now = datetime(2027, 11, 5, 12, 30, tzinfo=timezone.utc)
    with patch.object(t2m_pipeline, "_now", return_value=now):
        t2m_pipeline.run_pipeline()

    # The 7 valid months of the November issue, across the year boundary
    valid_months = [11, 12, 1, 2, 3, 4, 5]
    assert mock_get_raw_data.call_args_list == [
        call(year=2027, issued_month=11, fc_month=month) for month in valid_months
    ]
    assert mock_process_data.call_args_list == [
        call(f"file_{month}.grib", 2027) for month in valid_months
    ]


@patch("src.pipelines.seas5_pipeline.SEAS5Pipeline.get_raw_data")
def test_t2m_update_before_the_delivery_holds_temperature_is_refused(
    mock_get_raw_data, t2m_pipeline
):
    # The December 2026 issue is MARS-only, and MARS has no route for --update
    t2m_pipeline.is_update = True
    t2m_pipeline.start_year = t2m_pipeline.end_year = None
    now = datetime(2026, 12, 23, tzinfo=timezone.utc)
    with patch.object(t2m_pipeline, "_now", return_value=now):
        with pytest.raises(ValueError, match="2026-12 issue comes from the MARS"):
            t2m_pipeline.run_pipeline()
    mock_get_raw_data.assert_not_called()


@patch("src.pipelines.seas5_pipeline.SEAS5Pipeline.get_raw_data")
@pytest.mark.parametrize("years", [(2026, 2027), (2027, 2027)])
def test_t2m_year_range_reaching_the_delivery_years_is_refused(
    mock_get_raw_data, t2m_pipeline, years
):
    # An issue must never come from both sources. Refused before any request,
    # so the MARS-only years of the range are not retrieved either
    t2m_pipeline.start_year, t2m_pipeline.end_year = years
    now = datetime(2028, 9, 1, tzinfo=timezone.utc)
    with patch.object(t2m_pipeline, "_now", return_value=now):
        with pytest.raises(ValueError, match="only used up to 2026"):
            t2m_pipeline.run_pipeline()
    mock_get_raw_data.assert_not_called()


def test_t2m_rejects_backfill(t2m_pipeline):
    t2m_pipeline.backfill = True
    with pytest.raises(ValueError, match="--backfill is not supported for 't2m'"):
        t2m_pipeline.run_pipeline()


def test_t2m_update_with_a_year_range_is_refused(t2m_pipeline):
    # Two requests in one: doing only one of them would hide the other
    t2m_pipeline.is_update = True
    t2m_pipeline.start_year, t2m_pipeline.end_year = 2020, 2020
    with pytest.raises(ValueError, match="--update takes no year range"):
        t2m_pipeline.run_pipeline()


@pytest.mark.parametrize("flag", ["is_update", "backfill"])
def test_precip_members_reject_update_and_backfill(precip_members_pipeline, flag):
    # A variable with no delivery only has the archive, which never holds the
    # latest forecast, so these modes cannot work
    setattr(precip_members_pipeline, flag, True)
    with pytest.raises(ValueError, match="only retrieved from the MARS archive"):
        precip_members_pipeline.run_pipeline()


@patch("src.pipelines.seas5_pipeline.SEAS5Pipeline.process_data")
@patch("src.pipelines.seas5_pipeline.SEAS5Pipeline.get_raw_data")
def test_precip_members_still_take_2027_from_mars(
    mock_get_raw_data, mock_process_data, precip_members_pipeline
):
    # The refusal of delivery years is only for a variable that has a delivery
    precip_members_pipeline.start_year = precip_members_pipeline.end_year = 2027
    now = datetime(2028, 9, 1, tzinfo=timezone.utc)
    with patch.object(precip_members_pipeline, "_now", return_value=now):
        precip_members_pipeline.run_pipeline()
    assert mock_get_raw_data.call_args_list == [call(year=2027)]


@patch("src.pipelines.seas5_pipeline.SEAS5Pipeline.process_data")
@patch("src.pipelines.seas5_pipeline.SEAS5Pipeline.get_raw_data")
def test_precip_update_with_backfill_keeps_its_routes(
    mock_get_raw_data, mock_process_data, precip_pipeline
):
    # Precipitation's routes are not the temperature ones: --backfill is not
    # refused, and --update reads this month's issue whatever the year range
    precip_pipeline.is_update = precip_pipeline.backfill = True
    with patch("src.pipelines.seas5_pipeline.datetime") as mock_datetime, patch.object(
        precip_pipeline, "check_coverage", return_value=([], 100.0)
    ):
        mock_datetime.today.return_value = datetime(2027, 1, 5)
        precip_pipeline.run_pipeline()

    assert mock_get_raw_data.call_args_list == [
        call(year=2027, issued_month=1, fc_month=month) for month in range(1, 8)
    ]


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


def read_member_store(pipeline):
    return xr.open_dataset(
        pipeline.member_store.local_root, engine="zarr", chunks=None
    )


def test_t2m_members_are_stored_and_their_mean_matches_the_cogs(t2m_pipeline):
    ds = mars_dataset("t2m", 273.15, ["2020-01-01", "2020-02-01"], [1, 2])
    # Give every cell its own value so that a mix-up of cells or members shows
    ds["t2m"] = ds.t2m + np.arange(ds.t2m.size, dtype="float32").reshape(ds.t2m.shape)
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        t2m_pipeline.process_data("t2m_2020.grib", 2020)

    store = read_member_store(t2m_pipeline)
    for issued in ["2020-01-01", "2020-02-01"]:
        got = store.sel(issued=issued)
        # Members are kept exactly as retrieved, in Kelvin, member i in slot i
        expected = ds.t2m.sel(time=issued).transpose(
            "forecastMonth", "number", "latitude", "longitude"
        )
        np.testing.assert_array_equal(got.t2m.values[:2, :3], expected.values)
        assert np.isnan(got.t2m.values[:2, 3:]).all()
        assert got.t2m_n_members.values.tolist() == [3, 3, 0, 0, 0, 0, 0]
        # The condition for ever deleting a GRIB: the stored mean, converted the
        # way the pipeline converts it, is the COG value for value
        for leadtime in [0, 1]:
            cog = rxr.open_rasterio(
                t2m_pipeline.local_processed_dir
                / f"t2m_em_i{issued}_lt{leadtime}.tif"
            )
            stored_mean = got.t2m_mean.sel(leadtime=leadtime).values
            np.testing.assert_array_equal(cog.values[0], stored_mean - 273.15)
            # A COG rebuilds its coordinates from a transform, hence the tolerance
            np.testing.assert_allclose(cog.y.values, store.y.values, atol=1e-9)
            np.testing.assert_allclose(cog.x.values, store.x.values, atol=1e-9)
    assert store.t2m.attrs["units"] == "K"
    # Not under the prefixes that readers of the COGs list
    assert not t2m_pipeline.member_store.path.startswith(("seas5/", "seas5-t2m/"))


def test_precip_has_no_member_store(precip_pipeline):
    # The scheduled precipitation job must be untouched and not need zarr
    assert precip_pipeline.member_store is None
    ds = mars_dataset("tprate", ONE_MM_PER_DAY, ["2020-01-01"], [1, 2])
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        precip_pipeline.process_data("tprate_2020.grib", 2020)
    assert len(list(precip_pipeline.local_processed_dir.glob("*.tif"))) == 2


def test_member_store_failure_stops_the_run_before_the_issue_gets_cogs(t2m_pipeline):
    ds = mars_dataset("t2m", 273.15, ["2020-01-01", "2020-02-01"], [1, 2])
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        with patch.object(
            t2m_pipeline.member_store, "write_issue", side_effect=OSError("blob down")
        ):
            with pytest.raises(OSError, match="blob down"):
                t2m_pipeline.process_data("t2m_2020.grib", 2020)
    assert list(t2m_pipeline.local_processed_dir.glob("*.tif")) == []


def test_members_out_of_order_are_refused(t2m_pipeline):
    ds = mars_dataset("t2m", 273.15, ["2020-01-01"], [1, 2])
    ds = ds.assign_coords(number=[0, 2, 3])
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        with pytest.raises(ValueError, match="expected 0 to 2 in order"):
            t2m_pipeline.process_data("t2m_2020.grib", 2020)
    assert not t2m_pipeline.member_store.local_root.exists()


def t2m_delivery_file(issued, valid_time):
    """
    One delivery file holding both variables. Every temperature cell has its
    own value, so that a mix-up of cells or members shows.
    """
    ds = delivery_dataset(
        {"tprate": ONE_MM_PER_DAY, "t2m": 273.15}, issued=issued, valid_time=valid_time
    )
    ds["t2m"] = ds.t2m + np.arange(ds.t2m.size, dtype="float32").reshape(ds.t2m.shape)
    return ds


def test_delivery_file_gives_a_t2m_cog_and_stores_that_lead_times_members(
    t2m_pipeline,
):
    # A file's `valid_time` is the end of the month it covers: this one is
    # February, lead time 1 of the January issue
    ds = t2m_delivery_file(issued="2027-01-01", valid_time="2027-03-01")
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        t2m_pipeline.process_data("new_file.grib", 2027)

    written = [p.name for p in t2m_pipeline.local_processed_dir.glob("*.tif")]
    assert written == ["t2m_em_i2027-01-01_lt1.tif"]
    cog = rxr.open_rasterio(t2m_pipeline.local_processed_dir / written[0])
    assert cog.sizes["band"] == 1
    assert cog.attrs["units"] == "degC"
    assert (cog.attrs["year_valid"], cog.attrs["month_valid"]) == (2027, 2)
    # Members of the first cell hold 273.15 K, 286.15 K and 299.15 K: 13 degC
    np.testing.assert_allclose(cog.values[0, 0, 0], 13.0, atol=1e-3)

    store = read_member_store(t2m_pipeline)
    got = store.sel(issued="2027-01-01")
    assert got.t2m_n_members.values.tolist() == [0, 3, 0, 0, 0, 0, 0]
    # Members are kept exactly as delivered, in Kelvin, member i in slot i
    np.testing.assert_array_equal(got.t2m.values[1, :3], ds.t2m.values)
    assert np.isnan(got.t2m.values[1, 3:]).all()
    assert store.t2m.attrs["units"] == "K"
    # As for MARS: the stored mean, converted, is the COG value for value
    np.testing.assert_array_equal(cog.values[0], got.t2m_mean.values[1] - 273.15)
    np.testing.assert_allclose(cog.y.values, store.y.values, atol=1e-9)
    np.testing.assert_allclose(cog.x.values, store.x.values, atol=1e-9)


def test_t2m_delivery_query_never_reads_an_old_name(t2m_pipeline):
    # The old `T8L` files hold precipitation only. Falling back to one would
    # end in "has no 't2m'", which hides that the new file has not arrived
    t2m_pipeline.aws_bucket_name = "bucket"
    new_file = "uno_t9_ifs-seas_od_msmm_fcmean_20270101T000000Z_202701_M01"
    old_file = "T8L0101000001______1"
    with patch(
        "src.pipelines.seas5_pipeline.fsspec.filesystem",
        return_value=FakeDelivery([old_file]),
    ):
        with pytest.raises(FileNotFoundError) as error:
            t2m_pipeline.query_api(2027, issued_month=1, fc_month=1)

    assert f"{new_file}.grib is not in the real-time delivery" in str(error.value)
    assert "T8L" not in str(error.value)
    assert list(t2m_pipeline.local_raw_dir.iterdir()) == []


def test_delivery_members_are_read_without_decoding_unused_coordinates(
    t2m_pipeline,
):
    # A real delivery file has a `step` coordinate the pipeline never uses, and
    # decoding it fails with some pandas versions (found on a local run against
    # the December 2026 files). Reading the members must not depend on it
    import dask
    import dask.array

    def undecodable():
        raise AssertionError("the unused `step` coordinate was decoded")

    step = dask.array.from_delayed(
        dask.delayed(undecodable)(), shape=(), dtype="timedelta64[ns]"
    )
    ds = t2m_delivery_file(issued="2027-01-01", valid_time="2027-02-01")
    ds = ds.assign_coords(step=((), step))
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        t2m_pipeline.process_data("new_file.grib", 2027)

    got = read_member_store(t2m_pipeline).sel(issued="2027-01-01")
    assert got.t2m_n_members.values.tolist() == [3, 0, 0, 0, 0, 0, 0]
    assert len(list(t2m_pipeline.local_processed_dir.glob("*.tif"))) == 1


def test_delivery_files_of_one_issue_build_up_in_the_store(t2m_pipeline):
    # The delivery is one file per lead time, so an issue is written in 7 parts
    first = t2m_delivery_file(issued="2027-01-01", valid_time="2027-02-01")
    second = t2m_delivery_file(issued="2027-01-01", valid_time="2027-03-01") + 5
    for ds in (first, second):
        with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
            t2m_pipeline.process_data("new_file.grib", 2027)

    got = read_member_store(t2m_pipeline).sel(issued="2027-01-01")
    assert got.t2m_n_members.values.tolist() == [3, 3, 0, 0, 0, 0, 0]
    np.testing.assert_array_equal(got.t2m.values[0, :3], first.t2m.values)
    np.testing.assert_array_equal(got.t2m.values[1, :3], second.t2m.values)


def test_delivery_member_store_failure_leaves_no_cog(t2m_pipeline):
    ds = t2m_delivery_file(issued="2027-01-01", valid_time="2027-02-01")
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        with patch.object(
            t2m_pipeline.member_store,
            "write_issue",
            side_effect=OSError("blob down"),
        ):
            with pytest.raises(OSError, match="blob down"):
                t2m_pipeline.process_data("new_file.grib", 2027)
    assert list(t2m_pipeline.local_processed_dir.glob("*.tif")) == []


def test_delivery_file_from_another_year_reaches_neither_store_nor_cog(
    t2m_pipeline,
):
    ds = t2m_delivery_file(issued="2026-01-01", valid_time="2026-02-01")
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        with pytest.raises(ValueError, match="Year mismatch"):
            t2m_pipeline.process_data("new_file.grib", 2027)
    assert not t2m_pipeline.member_store.local_root.exists()
    assert list(t2m_pipeline.local_processed_dir.glob("*.tif")) == []


@pytest.fixture
def precip_members_pipeline(tmp_path, monkeypatch):
    # Its own directory, so it can run next to the other pipelines in one test
    base = tmp_path / "precip_members"
    base.mkdir()
    return make_pipeline(base, monkeypatch, config_name="seas5_precip_members")


def test_precip_members_fill_the_store_and_write_no_cogs(
    precip_members_pipeline, precip_pipeline
):
    ds = mars_dataset("tprate", ONE_MM_PER_DAY, ["2020-01-01", "2020-02-01"], [1, 2])
    ds["tprate"] = ds.tprate * (
        1 + np.arange(ds.tprate.size, dtype="float32").reshape(ds.tprate.shape)
    )
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        precip_members_pipeline.process_data("tprate_2020.grib", 2020)
        precip_pipeline.process_data("tprate_2020.grib", 2020)

    # The prod precipitation COGs already exist and must not be rewritten
    assert list(precip_members_pipeline.local_processed_dir.glob("*.tif")) == []

    store = read_member_store(precip_members_pipeline)
    assert store.tprate.attrs["units"] == "m s-1"
    for issued in ["2020-01-01", "2020-02-01"]:
        got = store.sel(issued=issued)
        expected = ds.tprate.sel(time=issued).transpose(
            "forecastMonth", "number", "latitude", "longitude"
        )
        np.testing.assert_array_equal(got.tprate.values[:2, :3], expected.values)
        assert got.tprate_n_members.values.tolist() == [3, 3, 0, 0, 0, 0, 0]
        # The stored mean, converted as the precipitation pipeline converts it,
        # is the COG that pipeline writes from the same file
        for leadtime in [0, 1]:
            cog = rxr.open_rasterio(
                precip_pipeline.local_processed_dir
                / f"precip_em_i{issued}_lt{leadtime}.tif"
            )
            stored_mean = got.tprate_mean.sel(leadtime=leadtime).values
            np.testing.assert_array_equal(
                cog.values[0], stored_mean * 1000 * 3600 * 24
            )


def test_precip_members_share_raw_files_and_store_but_take_every_year_from_mars(
    precip_members_pipeline, precip_pipeline
):
    # Same raw path and file names: the yearly GRIBs already in blob are reused
    assert precip_members_pipeline.raw_path == precip_pipeline.raw_path
    assert precip_members_pipeline._generate_raw_filename(
        2000
    ) == precip_pipeline._generate_raw_filename(2000)
    # Delivery years too come from MARS, as delivery files are not kept
    assert precip_members_pipeline._source(2025) == "mars"
    assert precip_members_pipeline._generate_raw_filename(2025) == "tprate_2025.grib"
    # One store for both variables
    t2m_store = load_pipeline_config("seas5_t2m")["member_store"]
    assert precip_members_pipeline.member_store.path == t2m_store["path"]


def test_cogs_switched_off_holds_for_delivery_files_too(tmp_path, monkeypatch):
    # A members-only config that reads the delivery must not start writing COGs
    variable = dict(
        load_pipeline_config("seas5_precip_members")["variable"],
        realtime_start_year=2027,
    )
    pipeline = make_pipeline(
        tmp_path, monkeypatch, config_name="seas5_precip_members", variable=variable
    )
    ds = delivery_dataset(
        {"tprate": ONE_MM_PER_DAY}, issued="2027-01-01", valid_time="2027-02-01"
    )
    with patch("src.pipelines.seas5_pipeline.xr.open_dataset", return_value=ds):
        pipeline.process_data("new_file.grib", 2027)

    assert list(pipeline.local_processed_dir.glob("*.tif")) == []
    got = read_member_store(pipeline).sel(issued="2027-01-01")
    assert got.tprate_n_members.values.tolist() == [3, 0, 0, 0, 0, 0, 0]


def test_cogs_switched_off_without_a_member_store_is_rejected(tmp_path, monkeypatch):
    with pytest.raises(ValueError, match="would retrieve data and write nothing"):
        make_pipeline(tmp_path, monkeypatch, write_cogs=False)
