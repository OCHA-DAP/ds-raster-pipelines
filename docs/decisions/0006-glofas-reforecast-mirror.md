---
status: proposed
date: 2026-12-31
---

# Mirror the GloFAS v5 reforecast as one Zarr store indexed by cell, start date, year, lead and member

## Context and Problem Statement

A trigger fires on the forecast, so its skill has to be measured on forecasts: the reforecast, which is the forecast re-run for past dates. The Copernicus Early Warning Data Store (EWDS) serves it one start date at a time, in a queue that takes about 1 hour 45 minutes per request, as a 25 GB file for the whole globe. No analysis can be built on requests like that. What to mirror was decided in the benchmarking repo ([its ADR 0004](https://github.com/OCHA-DAP/ds-google-ai-climate-benchmarking/blob/main/docs/decisions/0004-glofas-reforecast-mirror.md), [issue 6](https://github.com/OCHA-DAP/ds-google-ai-climate-benchmarking/issues/6)): GloFAS v5, cells with at least 250 km² upstream, lead times 1 to 15 days, all 11 members, one calendar cycle from reference year 2026. This record decides how the mirror is laid out and built.

The shape of the product drives the layout:

* The reforecast has 95 start dates a year (the 1st, 5th, 9th ... 29th of each month). For each, EWDS holds the forecast started on that calendar day in each of the 20 years before the reference year. Reference year 2026 gives 2006 to 2025.
* One request returns one start date: 20 years, the lead times asked for, a control run and 10 perturbed members. A request cannot span start dates.
* 1,456,656 of the 6,221,926 land cells have at least 250 km² upstream. One start date for those cells is 19 GB uncompressed, and the whole mirror 1.8 TB.

## Considered Options

* One array `q[cell, start, year, lead, member]`, with every file of the store holding one start date
* One array with a single time axis of the 1,900 forecast start times in order
* The same array with files that span all start dates of a block of cells
* One store per start date

## Decision Outcome

Chosen option: "One array `q[cell, start, year, lead, member]`, with every file of the store holding one start date", because a request then writes whole files once and nothing is ever rewritten, and a cell's whole reforecast is still a fixed, small number of reads.

Layout, in the `global` container under `glofas/v5/reforecast/`:

* `q.zarr`: `q[cell, start, year, lead, member]`, float32, m³/s.
  * `cell`: the cells with at least 250 km² upstream, in the order of the reanalysis index. The array `cell` gives each row's cell number in the reanalysis mirror, so one cell number addresses both stores.
  * `start`: the 95 start dates of the calendar, as `MM-DD`.
  * `year`: 2006 to 2025.
  * `lead`: 1 to 15 days. The value at lead L is the mean discharge over the 24 hours ending L days after the start, the same end-of-window stamp as the reanalysis.
  * `member`: 0 is the control run, 1 to 10 the perturbed members.
* `cells.parquet`: one row per cell of the store, with the reanalysis cell number.
* `q.zarr/_loaded/<MM-DD>.json`: one record per loaded start date. A start date is only readable if it has one.
* `bronze/`: the zip files as EWDS served them, and the request ledger.

Details that follow from it:

* **Shards of 4,096 cells by one start date, chunks of 32 cells by one start date**, each holding all years, leads and members. A request fills 356 shards and they are never written again. A cell's full reforecast is 95 reads of about 0.4 MB uncompressed each. The shard index is at the start of each file, as in the reanalysis store.
* **One reference year, recorded on the store.** Reforecasts of the same past date differ between reference years, because the weather model behind them changes. The store holds reference year 2026 only and says so.
* **Requests are built from what EWDS says it holds.** The run reads the dataset's published constraints, takes the start dates listed for the reference year, and reports the ones not yet published. It does not guess a date and wait in the queue to be refused.
* **The key is never the shared one.** The run must be given a Databricks secret holding its own Copernicus key, and stops without it. A reforecast request holds a key for 1 hour 45 minutes, which the monitoring jobs on the shared key cannot wait out ([issue 96](https://github.com/OCHA-DAP/ds-raster-pipelines/issues/96)).
* **Checks before writing.** A start date is assembled in memory and written only when the whole of it has passed: the file's version label, its start dates, years, lead times and members, the grid coordinates at the store's cells, and no missing value at any of them. A file that fails gets no record.
* **A zip with another version's files in it is refused unless allowed.** EWDS can answer a request for one version with the files of two (1 January 2027: a v4.0 pair beside the v5.0 pair, 50 GB instead of 25). Nobody asked for the second pair, so the run stops there by default. `--allow-other-versions` loads the wanted pair, never extracts the others, and names them in the load record.
* **Raw files are kept, in the Archive tier.** They are the only way to rebuild or to cut the store differently without a week in the queue. A file is moved to Archive once its start date is loaded and recorded. Reading one back takes hours of rehydration, which is acceptable for something needed once in years.
* **A bigger node than the other jobs.** One start date is 19 GB in memory and its zip and extracted files need about 50 GB of disk. The job runs on a 64 GB node; the reanalysis job's 14 GB node cannot hold it.
* **Resumable by ledger**, as the reanalysis mirror is: the request id, the downloaded file and the load record are each written when their step ends, and at most two requests are kept at EWDS at a time.

### Consequences

* Good, because a station's whole reforecast (20 years, 95 start dates, 15 leads, 11 members) is read in seconds, with the cell number the reanalysis already uses.
* Good, because each request's work is final when it is recorded. A stopped backfill loses nothing, and no step grows more expensive as the store fills.
* Good, because the store can be cut to 500 or 1,000 km² at read time for nothing.
* Bad, because a read across all start dates touches 95 files per block of cells. It is the price of never rewriting a file.
* Bad, because cells under 250 km², lead times past 15 days and other reference years are not in the store. Getting them means the raw files (for cells and members) or a new download (for leads and years).
* Bad, because the backfill takes about a week of one key's queue and about 2.4 TB of raw files.

## Pros and Cons of the Options

### One array `q[cell, start, year, lead, member]`, with every file of the store holding one start date

* Good, because the axes are what EWDS serves, so a request maps onto whole files.
* Good, because "the same calendar day across 20 years", which is how skill is computed, is one contiguous slice.
* Bad, because the forecast start time is two coordinates (start and year), which a reader has to combine.

### One array with a single time axis of the 1,900 forecast start times in order

* Good, because it reads like the real-time forecast archive: one start time per step.
* Bad, because a request delivers 20 start times spread 20 years apart along that axis. With any chunking that keeps a cell's record together, every request rewrites every file.

### The same array with files that span all start dates of a block of cells

* Good, because a cell's whole reforecast is one read.
* Bad, because every one of the 95 requests rewrites every file of the store, each time larger: about fifty times the store's size in writes over the backfill.

### One store per start date

* Good, because each request's output is self-contained.
* Bad, because a reader opens 95 stores for one cell, and the coordinates and cell index are copied 95 times.
