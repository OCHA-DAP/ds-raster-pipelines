# Pipelines for Analysis-Ready COGs

This repository contains code to create stores of cloud-optimized GeoTiFFs (COGs) from input raster data. Data is ingested from various sources and stored in a private Azure Storage Container.

## Data Sources

### 1. ECMWF SEAS5 Seasonal Forecasts

<details>

These forecasts contain 0.4 degree resolution global data on precipitation rates across 0-6 month lead-times. Historical data from as early as 1981 has been accessed via ECMWF's [Meteorological Archival and Retrieval System](https://www.ecmwf.int/en/forecasts/access-forecasts/access-archive-datasets) (MARS). See this [User Manual](https://www.ecmwf.int/sites/default/files/medialibrary/2017-10/System5_guide.pdf) for more details. Note: For more timely access than is provided by MARS, recent forecast data is populated from a private data order from ECMWF.

2 metre temperature (ensemble mean, degrees Celsius) is also available from the same forecasts. Issues from January 2027 come from the same private data order as precipitation, with all lead-times on the 5th of the month. Earlier issues come from MARS, which releases a forecast month once the month it covers has ended, so the 2026 issues are incomplete until their later lead-times are released. Temperature COGs are stored under `seas5-t2m/`, separately from precipitation under `seas5/`.

</details>

### 2. ECMWF ERA5 Reanalysis

<details>

The ERA5 reanalysis provides averaged monthly and hourly estimates of total precipitation across a 0.25 degree global grid. See [these docs](https://confluence.ecmwf.int/display/CKB/The+family+of+ERA5+datasets) for more information on the full family of ERA5 datasets.

</details>

### 3. IMERG Global Precipitation Measurement

<details>

NASA's [Integrated Multi-satellitE Retrievals for GPM](https://gpm.nasa.gov/data/imerg) (IMERG) generates estimated precipitation over the majority of Earth's surface based on  information from the GPM satellite constellation. See this [Technical Spec ](https://gpm.nasa.gov/resources/documents/imerg-v07-technical-documentation) for more details.

</details>

### 4. FloodScan: Near real-time and historical flood mapping

<details>

Atmospheric and Environmental Research (AER) [FloodScan's](https://www.aer.com/weather-risk-management/floodscan-near-real-time-and-historical-flood-mapping/) flood extent depiction products provide daily algorithmic delineation of
temporarily flooded and unflooded areas from satellite remote sensing observations. See this [Technical Spec ](https://www.aer.com/siteassets/files/floodscan_data_users_guide_v05r01_r03.pdf) for more details.

</details>

### 5. GloFAS river discharge reanalysis

<details>

The [GloFAS](https://global-flood.emergency.copernicus.eu/) consolidated reanalysis gives daily mean river discharge on a 0.05 degree global grid, from 1979 (version 4) or 1980 (version 5). It is downloaded from the [Copernicus Early Warning Data Store](https://ewds.climate.copernicus.eu/datasets/cems-glofas-historical), one global file per year. Unlike the other sources it is not stored as COGs: every land cell's full daily record is kept in one Zarr store per GloFAS version, so the history at any point is a small read. See [ADR 0004](docs/decisions/0004-glofas-reanalysis-mirror.md) for the layout.

This pipeline has its own entry point and its own Python environment. See [GloFAS setup](#glofas-setup) below.

</details>

### 6. GloFAS river discharge reforecast

<details>

The GloFAS reforecast is the forecast re-run for past dates: for each of 95 start dates in the calendar, the forecast started on that day in each of the last 20 years, with 11 members. It is what the skill of a forecast-based trigger is measured on. It is downloaded from the [Copernicus Early Warning Data Store](https://ewds.climate.copernicus.eu/datasets/cems-glofas-reforecast), one start date per request, and stored as one Zarr store (`global/glofas/v5/reforecast/q.zarr`) holding lead times 1 to 15 days for the cells with at least 250 km² upstream. Cells keep their numbers from the reanalysis mirror.

It runs in the GloFAS environment, through `run_glofas_reforecast.py`, and needs its own Copernicus key: see the [usage guide](docs/usage.md) and [ADR 0006](docs/decisions/0006-glofas-reforecast-mirror.md).

</details>

## Usage

All pipelines but GloFAS can be run as a CLI, via the `run_pipeline.py` entrypoint. GloFAS is run via `run_glofas_mirror.py`. For detailed usage instructions and options, see our [Pipeline Usage Guide](docs/usage.md).

Pipelines are run in production as [Jobs on Databricks](https://docs.databricks.com/en/jobs/create-run-jobs.html). Please reach out if you require access.


## Development Setup

1. Clone this repository and create a virtual Python (3.12.4) environment:

```
git clone https://github.com/OCHA-DAP/ds-raster-pipelines.git
python3 -m venv venv
source venv/bin/activate
```

2. Install Python dependencies:

```
pip install -r requirements.txt
pip install -r requirements-dev.txt
```

3. If processing `.grib` files using `xarray`, the `cfgrib` engine also requires an [ecCodes system dependency](https://confluence.ecmwf.int/display/ECC/ecCodes+installation). This can be installed with

```
sudo apt-get install libeccodes-dev
```

4. Create a local `.env` file with the following environment variables:

```
# Connection to Azure blob storage
DSCI_AZ_BLOB_DEV_SAS_WRITE=<provided-on-request>
DSCI_AZ_BLOB_PROD_SAS_WRITE=<provided-on-request>
STORAGE_ACCOUNT_DEV=<provided-on-request>
STORAGE_ACCOUNT_PROD=<provided-on-request>

# MARS API requests
ECMWF_API_URL=<provided-on-request>
ECMWF_API_EMAIL=<provided-on-request>
ECMWF_API_KEY=<provided-on-request>

# ECMWF AWS bucket
AWS_ACCESS_KEY_ID=<provided-on-request>
AWS_SECRET_ACCESS_KEY=<provided-on-request>
AWS_BUCKET_NAME=<provided-on-request>
AWS_DEFAULT_REGION=<provided-on-request>

# CDS API credentials
CDSAPI_URL=<provided-on-request>
CDSAPI_KEY=<provided-on-request>

# IMERG Authentication
IMERG_USERNAME=<provided-on-request>
IMERG_PASSWORD=<provided-on-request>

# FloodScan access urls
FLOODSCAN_SFED_URL_AF=<provided-on-request>
FLOODSCAN_SFED_URL_SA=<provided-on-request>
FLOODSCAN_SFED_URL_NA=<provided-on-request>
FLOODSCAN_SFED_URL_AA=<provided-on-request>
FLOODSCAN_MFED_URL_AF=<provided-on-request>
FLOODSCAN_MFED_URL_SA=<provided-on-request>
FLOODSCAN_MFED_URL_NA=<provided-on-request>
FLOODSCAN_MFED_URL_AA=<provided-on-request>

CONTAINER_RASTER='raster'
```

### GloFAS setup

The GloFAS mirror needs Zarr 3, which the pinned environment above cannot install, so it runs in a separate environment managed by [uv](https://docs.astral.sh/uv/) ([ADR 0005](docs/decisions/0005-glofas-in-its-own-uv-environment.md)). Nothing above changes: `requirements.txt` is still what every other pipeline uses.

```
uv sync --group glofas
uv run --group glofas python run_glofas_mirror.py --help
uv run --group glofas python -m pytest tests_glofas
```

Run each environment's own test folder: `tests/` in the pinned environment, `tests_glofas/` under uv.

To write to blob it reads `STORAGE_ACCOUNT_DEV` (or `_PROD`) and `DSCI_AZ_BLOB_DEV_SAS_WRITE` from the list above, plus the read token `DSCI_AZ_BLOB_DEV_SAS`. To request data it reads `CDSAPI_KEY`, or `~/.cdsapirc` if that is not set.

### Pre-Commit

All code is formatted according to black and flake8 guidelines. The repo is set-up to use pre-commit. Before you start developing in this repository, you will need to run

```
pre-commit install
```

You can run all hooks against all your files using

```
pre-commit run --all-files
```
