import os
from datetime import datetime, timezone

import fsspec
import numpy as np
import pandas as pd
import xarray as xr
from ecmwfapi import ECMWFService

from ..utils import leadtime_utils, raster_utils
from .pipeline import Pipeline

MAX_FORECAST_MONTHS = 7

# Converts the ensemble mean from the unit in the GRIB to the unit in the COG,
# keyed by the `variable.name` in the pipeline config
UNIT_CONVERSIONS = {
    # Total precipitation rate (m/s) to mm/day. See `tprate` description here:
    # https://codes.ecmwf.int/grib/param-db/260048
    "precip": lambda ds: ds * 1000 * 3600 * 24,
    # 2 metre temperature, Kelvin to degrees Celsius
    "t2m": lambda ds: ds - 273.15,
}


class SEAS5Pipeline(Pipeline):
    def __init__(self, mode, is_update, start_year, end_year, log_level, **kwargs):
        super().__init__(
            container_name=kwargs["container_name"],
            raw_path=kwargs["raw_path"],
            processed_path=kwargs["processed_path"],
            log_level=log_level,
            mode=mode,
            metadata=kwargs["metadata"],
            coverage=kwargs["coverage"],
            use_cache=kwargs["use_cache"],
        )
        self.backfill = kwargs["backfill"]
        self.is_update = is_update
        self.start_year = start_year
        self.end_year = end_year
        self.server = ECMWFService("mars")
        self.aws_bucket_name = os.getenv("AWS_BUCKET_NAME")
        self.bbox = kwargs["bbox"][mode]
        self.variable = kwargs["variable"]
        if self.variable["name"] not in UNIT_CONVERSIONS:
            raise ValueError(
                f"No unit conversion defined for variable '{self.variable['name']}'. "
                f"Expected one of {list(UNIT_CONVERSIONS)}."
            )
        self.member_store = self._member_store(kwargs.get("member_store"))
        # A config can switch the COGs off to fill the member store alone, for a
        # variable whose COGs already exist and must not be rewritten
        self.write_cogs = kwargs.get("write_cogs", True)
        if not self.write_cogs and self.member_store is None:
            raise ValueError(
                "`write_cogs` is off and no `member_store` is configured, so this "
                "run would retrieve data and write nothing."
            )

    def _member_store(self, config):
        """
        The Zarr store that keeps every ensemble member, for a variable whose
        config has a `member_store` block. None for a variable without one.
        """
        if config is None:
            return None
        # Imported here so that a variable without a member store, and the job
        # that runs it, does not need zarr installed
        from ..utils.member_store import MemberStore

        return MemberStore(
            mode=self.mode,
            container_name=self.container_name,
            path=config["path"],
            local_base_dir=self.base_dir,
            issued_start=config["issued_start"],
            issued_end=config["issued_end"],
            n_members=config["n_members"],
            n_leadtimes=MAX_FORECAST_MONTHS,
        )

    def _source(self, year):
        """
        Where the data for an issue year comes from: the monthly files from the
        real-time delivery ("aws") from `realtime_start_year` onwards, if the
        variable has one, and the MARS archive ("mars") otherwise.
        """
        realtime_start_year = self.variable["realtime_start_year"]
        if realtime_start_year is not None and year >= realtime_start_year:
            return "aws"
        return "mars"

    def _generate_raw_filename(
        self, year, issued_month=None, fc_month=None, fc_months=None
    ):
        if self._source(year) == "aws":
            # A file of the real-time delivery under ECMWF's new names, which carry
            # the issue date, the valid month and the forecast month (1 to 7).
            # `fc_month` is the valid month.
            leadtime = leadtime_utils.to_leadtime(issued_month, fc_month)
            valid_year = leadtime_utils.to_fc_year(issued_month, year, leadtime)
            return (
                f"uno_t9_ifs-seas_od_msmm_fcmean_{year}{issued_month:02}01T000000Z_"
                f"{valid_year}{fc_month:02}_M{leadtime + 1:02}.grib"
            )
        elif issued_month is None:
            return f"{self.variable['raw_prefix']}_{year}.grib"
        elif not fc_months:
            raise ValueError(
                f"A MARS request for a single issue month ({year}-{issued_month:02}) "
                "needs the list of forecast months to retrieve (fc_months)."
            )
        else:
            # A MARS request for one issue date and only some of its forecast months.
            # The forecast months are in the name so that a cached file is never
            # mistaken for a later, more complete request.
            return (
                f"{self.variable['raw_prefix']}_{year}-{issued_month:02}"
                f"_fc{fc_months[0]}-{fc_months[-1]}.grib"
            )

    def _old_delivery_filename(self, issued_month, fc_month):
        """
        The name of a real-time delivery file before ECMWF's new names. It has no
        year, so each file is replaced by the same month of the next year's issue.
        """
        return f"T8L{issued_month:02}010000{fc_month:02}______1.grib"

    def _delivery_path(self, filename):
        # Files in the delivery don't have `.grib`
        return f"s3://{self.aws_bucket_name}/ecmwf/{filename.removesuffix('.grib')}"

    def _generate_processed_filename(self, issued_date, leadtime):
        return f"{self.variable['processed_prefix']}_em_i{issued_date}_lt{leadtime}.tif"

    def query_api(self, year, issued_month=None, fc_month=None, fc_months=None):
        if self._source(year) == "aws":
            fs = fsspec.filesystem("s3")
            new = self._generate_raw_filename(year, issued_month, fc_month)
            names = [new]
            if self.variable.get("old_delivery_names", False):
                # ECMWF is moving the delivery to new file names. Until the old
                # files stop, read the old one where the new one isn't there
                # yet. The two hold the same precipitation (checked for the
                # December 2026 issue). The old files hold nothing else, so
                # only a config that asks for them gets this.
                names.append(self._old_delivery_filename(issued_month, fc_month))
            available = [name for name in names if fs.exists(self._delivery_path(name))]
            if not available:
                missing = (
                    f"Neither {new} nor {names[1]} is"
                    if len(names) == 2
                    else f"{new} is not"
                )
                raise FileNotFoundError(
                    f"{missing} in the real-time delivery, for the "
                    f"{year}-{issued_month:02} issue and valid month {fc_month:02}."
                )
            filename = available[0]
            self.logger.info(f"Reading {filename} from the real-time delivery")
            with fs.open(self._delivery_path(filename)) as f:
                with open(self.local_raw_dir / filename, "wb") as temp_file:
                    temp_file.write(f.read())
        else:
            filename = self._generate_raw_filename(
                year, issued_month=issued_month, fc_months=fc_months
            )
            bbox_str = "/".join(
                [
                    str(round(coord, 1))
                    for coord in [
                        self.bbox[3],
                        self.bbox[0],
                        self.bbox[1],
                        self.bbox[2],
                    ]
                ]
            )
            # All issue dates in the year, unless a single issue month is requested
            start_date = pd.to_datetime(f"{year}-{issued_month or 1:02}-01")
            end_date = pd.to_datetime(f"{year}-{issued_month or 12:02}-01")
            date_range = pd.date_range(start=start_date, end=end_date, freq="MS")
            dates_use = "/".join([date.strftime("%Y-%m-%d") for date in date_range])

            # Pre 2016 has 25 ensemble members and then 51 afterwards
            if year <= 2016:
                ensemble_members = "/".join([str(i) for i in range(25)])
            else:
                ensemble_members = "/".join([str(i) for i in range(51)])

            # See docs for more details on parameters:
            # https://confluence.ecmwf.int/display/UDOC/Keywords+in+MARS+and+Dissemination+requests?src=contextnavpagetreemode
            self.server.execute(
                {
                    "class": "od",  # operational archive
                    "date": dates_use,
                    "expver": "0001",  # model version
                    "fcmonth": "/".join(
                        str(m) for m in fc_months or range(1, MAX_FORECAST_MONTHS + 1)
                    ),  # forecast months
                    "levtype": "sfc",  # surface horizontal level
                    "method": "1",
                    "area": bbox_str,
                    "grid": "0.4/0.4",
                    "number": ensemble_members,
                    "origin": "ecmf",
                    "param": self.variable["mars_param"],
                    "stream": "msmm",  # multi-model seasonal forecast atmospheric monthly means
                    "system": "5",
                    "time": "00:00:00",
                    "type": "fcmean",  # forecast mean
                    "target": "output",
                },
                self.local_raw_dir / filename,
            )
        self.save_raw_data(filename)
        return filename

    def _to_cog(self, ds_mean):
        """Converts an ensemble mean to the unit and names the COG is stored in."""
        ds_mean = UNIT_CONVERSIONS[self.variable["name"]](ds_mean)
        return ds_mean.rename(
            {
                self.variable["grib_name"]: self.variable["band_name"],
                "latitude": "y",
                "longitude": "x",
            }
        )

    def process_data(self, raw_filename, year):
        raw_file_path = self.local_raw_dir / raw_filename

        # 2024 data from AWS source will just have `number`, `latitude`, and `longitude` dimensions
        # The month and fc_month are in the filename. Whereas the archived data pre 2024
        # will also contain `forecastMonth` and `time` dimensions that need to be parsed.
        if self._source(year) == "aws":
            ds = xr.open_dataset(
                raw_file_path,
                engine="cfgrib",
                filter_by_keys={"dataType": "fcmean"},
                indexpath=(""),
            )
            # ECMWF's new delivery files hold 2 m temperature as well as
            # precipitation, so keep only this config's variable
            name = self.variable["grib_name"]
            if name not in ds.data_vars:
                raise ValueError(
                    f"{raw_filename} has no '{name}'. It holds {list(ds.data_vars)}."
                )
            ds = ds[[name]]
        else:
            ds = xr.open_dataset(
                raw_file_path,
                engine="cfgrib",
                drop_variables=["surface", "values"],
                backend_kwargs=dict(
                    time_dims=("time", "forecastMonth"), indexpath=("")
                ),
            )

        # Data coming from the AWS S3 bucket is structured slightly differently
        if self._source(year) == "aws":
            if self.member_store is not None:
                # The members are written too, so decode them once here for
                # both (51 global members of one lead time are 83 MB). Only the
                # members: `ds.load()` would also decode the file's `step`
                # coordinate, which nothing uses and some pandas versions
                # cannot decode.
                ds = ds.assign({name: ds[name].variable.load()})
            ds_file_mean = ds.mean(dim="number")
            ds_mean = self._to_cog(ds_file_mean)

            # Picking up dates from file metadata and checking year
            date_issued = pd.Timestamp(ds_mean['time'].values)

            # For more context: https://knowledge.base.unocha.org/wiki/spaces/DSCI/pages/4606656519/Help+How+do+I+interpret+the+valid_date+attribute # noqa
            date_valid = pd.Timestamp(ds_mean['valid_time'].values) - pd.DateOffset(months=1)

            if date_issued.year != year:
                raise ValueError(f"Year mismatch: The year in the file {date_issued.year} and the current year {year} do not match.") # noqa

            ds_mean, filename = self.process_after_2024(
                ds_mean, date_issued, date_valid
            )
            if self.member_store is not None:
                # After the year and date checks, so a file from another issue
                # never reaches the store, and before the COG, as for MARS: a
                # failure here stops the run with no COG written
                self._write_members(
                    ds, ds_file_mean, date_issued, leadtime=self.metadata["leadtime"]
                )
            if self.write_cogs:
                self.save_processed_data(ds_mean, filename)

        # This data will be coming from the MARS API
        else:
            # A MARS file holds several issue dates and forecast months, so `time`
            # and `forecastMonth` are dimensions here (and there is no `valid_time`).
            # A request for a single issue date or forecast month comes back with
            # that coordinate as a scalar, so restore it as a dimension.
            for dim in ("time", "forecastMonth"):
                if dim not in ds.dims:
                    ds = ds.expand_dims(dim)

            file_years = set(pd.DatetimeIndex(ds.time.values).year)
            if file_years != {year}:
                raise ValueError(f"Year mismatch: The years in the file {sorted(file_years)} and the requested year {year} do not match.") # noqa

            issued_dates = ds.time.values
            forecast_months = ds.forecastMonth.values
            for issued_date in issued_dates:
                issued_date_formatted = pd.to_datetime(issued_date).strftime("%Y-%m-%d")
                # Average one issue date at a time. The file is read lazily, so this
                # holds one issue's members in memory (about 0.6 GB for 51 global
                # members, 1.6 GB at peak while averaging) instead of
                # the whole year (about 7 GB).
                ds_issue = ds.sel({"time": issued_date})
                if self.member_store is not None:
                    # The members are written too, so decode the issue once here
                    # for both (measured peak 2.3 GB for 51 global members)
                    ds_issue = ds_issue.load()
                ds_issue_mean = ds_issue.mean(dim="number")
                if self.member_store is not None:
                    # The store gets the same mean the COGs are made from, in the
                    # unit of the GRIB. A failure here stops the run: COGs without
                    # their members would look complete and not be.
                    self._write_members(ds_issue, ds_issue_mean, issued_date)
                if not self.write_cogs:
                    continue
                ds_sel = self._to_cog(ds_issue_mean)
                for month in forecast_months:
                    leadtime = month - 1
                    filename = self._generate_processed_filename(
                        issued_date_formatted, leadtime
                    )

                    ds_sel_month = ds_sel.sel({"forecastMonth": month})
                    ds_sel_month = ds_sel_month.rio.write_crs(
                        "EPSG:4326", inplace=False
                    )

                    issued_year = int(issued_date_formatted[:4])
                    issued_month = int(issued_date_formatted[5:7])
                    self.metadata["year_issued"] = issued_year
                    self.metadata["month_issued"] = issued_month
                    self.metadata["year_valid"] = leadtime_utils.to_fc_year(
                        issued_month, issued_year, leadtime
                    )
                    self.metadata["month_valid"] = leadtime_utils.to_fc_month(
                        issued_month, leadtime
                    )
                    self.metadata["leadtime"] = leadtime
                    ds_sel_month = raster_utils.round_lat_lon(ds_sel_month, "y", "x")
                    self.save_processed_data(ds_sel_month, filename)

    def _write_members(self, ds_issue, ds_issue_mean, issued_date, leadtime=None):
        """
        Writes one issue's members and their mean to the member store.

        A MARS file holds an issue's lead times along `forecastMonth`. A delivery
        file holds a single lead time and has no such dimension, so its lead
        time is given as `leadtime`.
        """
        name = self.variable["grib_name"]
        members, mean = ds_issue[name], ds_issue_mean[name]
        if leadtime is not None:
            members = members.expand_dims(forecastMonth=[leadtime + 1])
            mean = mean.expand_dims(forecastMonth=[leadtime + 1])
        members = members.transpose("forecastMonth", "number", "latitude", "longitude")
        mean = mean.transpose("forecastMonth", "latitude", "longitude")
        numbers = members.number.values.tolist()
        if numbers != list(range(len(numbers))):
            raise ValueError(
                f"Issue {pd.Timestamp(issued_date).date()} has ensemble members "
                f"{numbers}, expected 0 to {len(numbers) - 1} in order. The store "
                "places member i in slot i, so a gap would mislabel members."
            )
        self.member_store.write_issue(
            name=name,
            attrs=self.variable["member_attrs"],
            issued=issued_date,
            leadtimes=members.forecastMonth.values - 1,
            members=members.values,
            mean=mean.values,
            # Rounded as the COG coordinates are, so both describe one grid
            y=np.round(members.latitude.values, 4),
            x=np.round(members.longitude.values, 4),
        )

    def process_after_2024(self, ds_mean, date_issued, date_valid):
        self.metadata["month_issued"] = date_issued.month
        self.metadata["year_issued"] = date_issued.year
        self.metadata["month_valid"] = date_valid.month
        self.metadata["year_valid"] = date_valid.year
        self.metadata["leadtime"] = leadtime_utils.to_leadtime(self.metadata["month_issued"],
                                                               self.metadata["month_valid"])
        ds_mean = raster_utils.round_lat_lon(ds_mean, "y", "x")
        ds_mean = ds_mean.rio.write_crs("EPSG:4326", inplace=False)
        issued_date_formatted = f"{self.metadata['year_issued']}-{self.metadata['month_issued']:02}-01"

        if np.datetime64(issued_date_formatted) != ds_mean.time.values:
            raise ValueError(
                f"Date mismatch: {np.datetime64(issued_date_formatted)} does not match dataset time {ds_mean.time.values}"
                # noqa
            )

        filename = self._generate_processed_filename(
            issued_date_formatted, self.metadata["leadtime"]
        )
        return ds_mean, filename

    def _now(self):
        return datetime.now(timezone.utc)

    def run_mars_archive(self):
        """
        Retrieves every issue from `start_year` to `end_year` from the MARS archive.

        MARS only releases a forecast month once the month it covers has ended
        (see `leadtime_utils.retrievable_forecast_months`), so recent issues are
        incomplete. A year where everything is released is retrieved in one
        request. Otherwise each issue is requested separately with only its
        released forecast months, and the ones held back are reported. Rerun
        later to pick those up.
        """
        if self.is_update or self.backfill:
            raise ValueError(
                f"'{self.variable['name']}' is only retrieved from the MARS archive, "
                "which does not hold the latest forecast, so --update and --backfill "
                "are not supported. Use --start-year and --end-year."
            )
        if self.start_year is None or self.end_year is None:
            raise ValueError("--start-year and --end-year are both required.")
        realtime_start_year = self.variable["realtime_start_year"]
        if realtime_start_year is not None and self.end_year >= realtime_start_year:
            # Checked before any request, so an issue never comes from both sources
            raise ValueError(
                f"'{self.variable['name']}' issues from {realtime_start_year} come "
                "from the real-time delivery (--update), so the MARS archive is "
                f"only used up to {realtime_start_year - 1}. Got --end-year "
                f"{self.end_year}."
            )

        now = self._now()
        all_fc_months = list(range(1, MAX_FORECAST_MONTHS + 1))
        withheld = []
        self.logger.info(
            f"Retrieving SEAS5 {self.variable['name']} from MARS "
            f"from {self.start_year} to {self.end_year}..."
        )
        for year in range(self.start_year, self.end_year + 1):
            released = {
                month: leadtime_utils.retrievable_forecast_months(
                    year, month, now, MAX_FORECAST_MONTHS
                )
                for month in range(1, 13)
            }
            if all(fc_months == all_fc_months for fc_months in released.values()):
                raw_filename = self.get_raw_data(year=year)
                self.process_data(raw_filename, year)
                continue

            for month, fc_months in released.items():
                withheld += [
                    f"i{year}-{month:02}_lt{fc_month - 1}"
                    for fc_month in all_fc_months
                    if fc_month not in fc_months
                ]
                if not fc_months:
                    continue
                raw_filename = self.get_raw_data(
                    year=year, issued_month=month, fc_months=fc_months
                )
                self.process_data(raw_filename, year)

        if withheld:
            self.logger.info(
                f"{len(withheld)} issue/leadtime combinations are not yet released "
                f"by MARS and were not retrieved: {', '.join(withheld)}"
            )
        self.logger.info(f"Completed SEAS5 {self.variable['name']} MARS retrieval.")

    def run_delivery_or_archive(self):
        """
        Runs a variable whose issues come from the real-time delivery from
        `realtime_start_year` and from the MARS archive before.

        --update reads this month's issue from the delivery. A year range goes
        to the archive (`run_mars_archive`), which refuses the delivery's years.
        """
        name = self.variable["name"]
        realtime_start_year = self.variable["realtime_start_year"]
        if self.backfill:
            # --backfill looks for issue dates with no COG at all. It would miss
            # an issue MARS has only partly released, and has no way to fetch
            # a missing one from MARS.
            raise ValueError(
                f"--backfill is not supported for '{name}'. Use --update for this "
                "month's issue from the real-time delivery, or --start-year and "
                f"--end-year for issues before {realtime_start_year} from the MARS "
                "archive."
            )
        if not self.is_update:
            self.run_mars_archive()
            return
        if self.start_year is not None or self.end_year is not None:
            raise ValueError(
                "--update takes no year range: it reads this month's issue from "
                "the real-time delivery. Run --start-year and --end-year separately."
            )

        now = self._now()
        if self._source(now.year) != "aws":
            raise ValueError(
                f"--update reads the real-time delivery, which holds '{name}' from "
                f"the {realtime_start_year} issues. The {now.year}-{now.month:02} "
                "issue comes from the MARS archive: use --start-year and --end-year."
            )
        self.logger.info(
            f"Retrieving the SEAS5 {name} {now.year}-{now.month:02} issue from the "
            "real-time delivery..."
        )
        for fc_month in leadtime_utils.leadtime_months(now.month, MAX_FORECAST_MONTHS):
            raw_filename = self.get_raw_data(
                year=now.year, issued_month=now.month, fc_month=fc_month
            )
            self.process_data(raw_filename, now.year)
        self.logger.info(f"Completed SEAS5 {name} update.")

    def run_pipeline(self):
        today = datetime.today()
        cur_year = today.year
        this_month = today.month
        max_leadtime_months = 7

        self.logger.info(f"Running SEAS5 pipeline in {self.mode} mode...")

        # A variable with no real-time delivery only ever comes from the archive
        if self.variable["realtime_start_year"] is None:
            self.run_mars_archive()
            return

        # Everything below is precipitation's own routing, kept for the config
        # that asks for it
        if not self.variable.get("legacy_routing", False):
            self.run_delivery_or_archive()
            return

        if self.backfill:
            self.logger.info("Checking for missing data and backfilling if needed...")
            missing_dates, coverage_pct = self.check_coverage()
            self.print_coverage_report()
            if missing_dates:
                for missing_date in missing_dates:
                    self.logger.debug(f"Getting data for {missing_date}...")
                    missing_month = missing_date.month
                    missing_year = missing_date.year
                    for fc_month in leadtime_utils.leadtime_months(
                        missing_month, max_leadtime_months
                    ):
                        raw_filename = self.get_raw_data(
                            year=missing_year,
                            issued_month=missing_month,
                            fc_month=fc_month,
                        )
                        self.process_data(raw_filename, missing_year)

        # Run for the latest available date
        if self.is_update:
            self.logger.info("Retrieving SEAS5 data from this month...")
            for fc_month in leadtime_utils.leadtime_months(
                this_month, max_leadtime_months
            ):
                raw_filename = self.get_raw_data(
                    year=cur_year, issued_month=this_month, fc_month=fc_month
                )
                self.process_data(raw_filename, cur_year)
        else:
            self.logger.info(
                f"Retrieving SEAS5 data from {self.start_year} to {self.end_year}..."
            )
            for year in range(self.start_year, self.end_year + 1):
                # TODO: May need updating when cur_year > 2024
                if year == cur_year:
                    for month in range(1, this_month + 1):
                        for fc_month in leadtime_utils.leadtime_months(
                            month, max_leadtime_months
                        ):
                            raw_filename = self.get_raw_data(
                                year=cur_year, issued_month=month, fc_month=fc_month
                            )
                            self.process_data(
                                raw_filename,
                                year,
                                issued_month=month,
                                fc_month=fc_month,
                            )
                else:
                    raw_filename = self.get_raw_data(year=year)
                    self.process_data(raw_filename, year)

        self.logger.info("Completed SEAS5 update.")
