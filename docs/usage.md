# Pipeline Usage

All pipelines can be run using the `run_pipeline.py` script from the command line.

## Basic Usage

```
python run_pipeline.py <pipeline_name> [options]
```

Replace `<pipeline_name>` with either `era5`, `seas5`, `imerg` or `floodscan`.

## Common Options

These options are available for both pipelines:

- `--mode {local,dev,prod}`: Specify the mode to run the pipeline in (default: local)
- `--log-level {DEBUG,INFO,WARNING,ERROR,CRITICAL}`: Set the logging level (default: INFO)
- `--use-cache`: Use cached raw data if available
- `--backfill`: Check for missing dates and backfill if necessary

## ERA5 Options

- `--start-year YEAR`: Start year for data processing. Min 1981.
- `--end-year YEAR`: End year for data processing. Max 2024.
- `--update`: Get data from **last month** if available

## SEAS5 Options

- `--start-year YEAR`: Start year for data processing. Min 1981.
- `--end-year YEAR`: End year for data processing. Max 2024.
- `--update`: Get data from **this month** if available
- `--variable {precip,t2m}`: Variable to retrieve (default: precip). `t2m` (2 metre temperature) has one source per issue (see `docs/decisions/0003`):
  - Issues from January 2027 come from the real-time delivery. `--update` reads this month's issue, with all 7 lead times. It takes no year range and only reads the current month, so a failed run has to be rerun within the month.
  - Issues up to December 2026 come from the MARS archive, with `--start-year` and `--end-year` (2026 at most). Forecast months that MARS has not released yet are skipped and listed in the log; rerun the same years later to pick them up.
  - `--backfill` is not supported.

## IMERG Options

- `--start-date DATE`, `-s DATE`: Start date to retrieve and process archival IMERG data (format: YYYY-MM-DD, default: yesterday)
- `--end-date DATE`, `-e DATE`: End date to retrieve and process archival IMERG data (format: YYYY-MM-DD, default: today)
- `--run {early,late}`, `-r {early,late}`: Specify 'early' for early run or 'late' for late run (default: late)
- `--version {6,7}`, `-v {6,7}`: IMERG version to use (7 is technically 07B, default: 7)
- `--create-auth-files`, `-caf`: Create authorization files for accessing IMERG datasets

## FloodScan Options

- `--start-date DATE`, `-s DATE`: Start date to retrieve and process FloodScan data (format: YYYY-MM-DD, default: yesterday)
- `--end-date DATE`, `-e DATE`: End date to retrieve and process FloodScan data (format: YYYY-MM-DD, default: yesterday)
- `--version {5}`, `-v {5}`: FloodScan version to use (5 is the only one supported at the moment)
- `--baseline-update [YEAR]`, `-b [YEAR]`: Generate the baseline lookup file for the 10 years previous to YEAR. Off by default; if passed without YEAR, the current year is used.
- `--update`: Get data from **yesterday** if available

## GloFAS reanalysis mirror

GloFAS is not run through `run_pipeline.py`. It has its own entry point and environment (see the README):

```
uv run --group glofas python run_glofas_mirror.py <command> --version {v4,v5} [options]
```

- `--version {v4,v5}`: GloFAS version. Required: each version is its own store.
- `--mode {local,dev,prod}`: where the mirror is kept (default: local, under `--local-dir`, default `test_local`)

Commands:

- `static`: download ECMWF's upstream-area and drain-direction maps and build the cell index. Skips what is there.
- `init`: create the empty store. Does nothing if it exists.
- `run --start-year YEAR --end-year YEAR`: for each year, request it from Copernicus, save the file, load it into the store and record it. Every step is skipped if already done, so a stopped run is started again with the same years.
  - `--max-queued N`: the mirror's requests kept at Copernicus at a time (default 2). The key is shared, and Copernicus serves one request per key at a time. The count is read from Copernicus, so it includes other runs and the other GloFAS version.
  - `--key-secret SCOPE/NAME`: a Databricks secret holding the Copernicus key to use in place of the shared team key. The run stops if it cannot be read, and does not fall back to the shared key.
  - `--protected-hours HH:MM-HH:MM`: UTC hours in which no request is made, because monitoring jobs need the key then (default 09:30-16:00). Requests made before are still collected. `none` makes requests at any hour.
  - `--ewds-timeout-h H`: a request that has been running for longer than this is dismissed and made again (default 6). One still waiting in the queue is left there.
  - `--allow-short-last-year`: accept an end year whose file stops before 1 January (the last year of the product). It is recorded as incomplete.
  - `--skip-version-check`: load without comparing each file with the other GloFAS version's store. A file that Copernicus labels as another version is refused in any case. The flag is only needed for a file that carries no version label and has no store to be compared with.
  - `--refresh-incomplete`: request again, with a new request, the years in the range that were loaded short, and load them over what is there. Without it a short year is left as it is. The year after a short year is refused until the short year is complete, because the missing days would sit in the middle of the loaded period.
  - `--href URL`: use a result link Copernicus already holds, for one year, and request nothing.
- `fetch`, `load`: the two halves of `run`.
- `status --start-year YEAR --end-year YEAR`: per year, the request, the saved file and the load record.

A year takes about 10 minutes at Copernicus, plus the queue, and about 10 minutes to load. On Databricks the job is `GloFAS Reanalysis Mirror` in `databricks.yml`.

## GloFAS reforecast mirror

The reforecast (the forecast re-run for past dates) has its own entry point, in the same environment as the reanalysis mirror:

```
uv run --group glofas python run_glofas_reforecast.py <command> [options]
```

- `--mode {local,dev,prod}`: where the mirror is kept (default: local)
- `--reference-year YEAR`: the year the reforecasts were produced in (default 2026). They cover the 20 years before it, and a store holds one reference year only.

Commands:

- `static`: take the cells with at least 250 km² upstream from the reanalysis mirror's cell index. The reanalysis mirror of the same version must exist.
- `init`: create the empty store. Does nothing if it exists.
- `run --key-secret SCOPE/NAME [--first MM-DD] [--last MM-DD]`: for each start date, request it from Copernicus, save the zip, check it, load it into the store and record it. Every step is skipped if already done, so a stopped run is started again with the same dates. Start dates are the 1st, 5th, 9th ... 29th of each month.
  - `--key-secret` is required. It names the Databricks secret that holds the Copernicus key to use. The reforecast never runs on the shared team key, because one request holds a key for about 1 hour 45 minutes.
  - Only start dates Copernicus lists for the reference year are requested. The others are reported and left for a later run.
  - `--max-queued N`: requests kept at Copernicus at a time (default 2).
  - `--allow-other-versions`: load a zip that also holds files of another GloFAS version. Copernicus can answer a request for one version with the files of two: on 1 January 2027 a request for version 5 came back with a v4.0 pair beside the v5.0 pair, in a zip twice the size. Without this flag the run stops at such a zip and leaves it in storage. With it, the v5.0 pair is loaded, the other files stay in the zip unread, and the load record names them. Also on `load`.
- `load`: load zips already in storage, for a rebuild.
- `status`: per start date, the request, the zip and the load record.

It needs a node with 64 GB of memory and about 50 GB of free local disk: one start date is assembled in memory before it is written. See `docs/decisions/0006-glofas-reforecast-mirror.md`.

## Examples

1. Run ERA5 pipeline in local mode for years 2020-2022:
   ```
   python run_pipeline.py era5 --mode local --start-year 2020 --end-year 2022
   ```

2. Run SEAS5 pipeline in dev mode with cached data, for 2020-2022:
   ```
   python run_pipeline.py seas5 --mode dev --start-year 2020 --end-year 2022 --use-cache
   ```

3. Update ERA5 data in production mode and backfill for missing dates:
   ```
   python run_pipeline.py era5 --mode prod --update --backfill
   ```

4. Run IMERG pipeline to get yesterday's data and save in production storage:
   ```
   python run_pipeline.py imerg --mode prod
   ```

5. Run FloodScan pipeline to get yesterday's data and save in production storage:
   ```
   python run_pipeline.py floodscan --mode prod --update
   ```

6. Run FloodScan pipeline to generate the baseline file using the 10 years prior to year parameter (2024 in this case):
   ```
   python run_pipeline.py floodscan --mode prod --baseline-update 2024
   ```

7. Retrieve SEAS5 2 metre temperature from MARS for 2016-2020 and save in dev storage:
   ```
   python run_pipeline.py seas5 --variable t2m --mode dev --start-year 2016 --end-year 2020
   ```

8. Get this month's SEAS5 2 metre temperature issue from the real-time delivery and save in production storage:
   ```
   python run_pipeline.py seas5 --variable t2m --mode prod --update
   ```

9. Show what is loaded in the GloFAS v5 mirror on dev storage:
   ```
   uv run --group glofas python run_glofas_mirror.py status --version v5 --mode dev --start-year 1980 --end-year 2025
   ```

Note: Ensure you have set up the necessary environment variables and dependencies before running the pipelines.
