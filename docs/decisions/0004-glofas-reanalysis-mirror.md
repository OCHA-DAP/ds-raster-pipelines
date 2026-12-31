---
status: accepted
date: 2026-12-31
---

# Mirror the GloFAS reanalysis as one sharded (cell, time) Zarr store per version

## Context and Problem Statement

Most of the team's flood frameworks run on GloFAS, and their thresholds and return periods come from its reanalysis (the model run over past weather). The only source is the Copernicus Early Warning Data Store (EWDS). It runs one request at a time per key, caps a request at about one year of days, and queues for hours. Each project has been fetching its own points, and those copies end in different years.

The cheapest request EWDS accepts is the whole globe for one year: about 10 minutes of server time and a 2.5 GB netCDF. One request per year therefore covers the record once. Where should that copy live, in what layout, and how is it extended each year?

A v4 mirror was built this way in November 2026 from a script in another repo, without review. This record puts that design up for review as it moves here, and extends it to v5, which became operational on 9 December 2026. The reforecast is a separate store and a separate decision: version 5, cells with at least 250 km² upstream and lead times 1 to 15 days were agreed in [ds-google-ai-climate-benchmarking issue 6](https://github.com/OCHA-DAP/ds-google-ai-climate-benchmarking/issues/6). That decision did not cover the reanalysis.

## Considered Options

* Keep fetching points from EWDS per project
* Keep only the yearly netCDF files
* Zarr with one chunk per cell spanning all time
* Zarr with one array per year
* One (cell, time) Zarr array, five-year chunks, sharded
* Parquet, long or wide

## Decision Outcome

Chosen option: "One (cell, time) Zarr array, five-year chunks, sharded", because it is the only layout that gives both a small read for one point's whole history and a yearly append that does not rewrite the store.

Layout, in the `global` container, one folder per GloFAS version (`v4`, `v5`):

* `glofas/<version>/reanalysis/q.zarr`: Zarr format 3. `q[cell, time]` is float32 in m³/s, with `time`, `lat`, `lon` and `uparea_km2` beside it.
* `glofas/<version>/reanalysis/cells.parquet`: one row per cell with its grid row and column, coordinates, upstream area and the cell it drains into.
* `glofas/<version>/reanalysis/bronze/`: the yearly files as EWDS served them, and the ledger of request ids.
* `glofas/<version>/reanalysis/static/`: ECMWF's upstream-area and drain-direction maps.
* `glofas/<version>/reanalysis/q.zarr/_loaded/<year>.json`: one record per loaded year.

The choices inside that layout:

* **Every land cell, not a river subset.** 6,221,926 cells, where the upstream-area map has a value. A cut would build one project's judgement into the archive, and the whole store is about 53 GB. Upstream area sits beside every cell, so readers filter. This differs from the reforecast, which holds about 25 times more values per cell and is cut at 250 km².
* **Shards of 4,096 cells by 1,826 days, chunks of 64 cells by 1,826 days, zstd.** One point's history is about ten reads of 150 KB. A new year rewrites one five-year block of shards, not the store.
* **The shard index at the start of each shard.** Azure Blob does not serve "last N bytes" ranges, and Zarr's default puts the index at the end, so every partial read of a shard from blob fails. Tested on the dev blob: index at the end fails, index at the start reads.
* **Time as EWDS stamps it.** The stamp marks the end of the 24-hour window, so a year's file runs from 2 January to 1 January. Some project copies shift this by a day and some do not. The mirror keeps the source's stamps and says so in the array attributes.
* **The time array counts days since 1979-01-01 in every version**, although v5 starts in 1980. Readers then need one rule.
* **The v5 time axis runs to 1 January 2031.** Days not yet loaded store nothing, and the load records say which days hold data, so new years load without rebuilding the store. The v4 axis stays as built (to 1 January 2026).
* **The yearly files are kept.** They allow a rebuild without EWDS, which the v4 load needed once.
* **Checks before writing.** The file's days must be consecutive and be that year's, and its coordinates must equal the index's: a file that fails either is refused before anything is written. Its missing values must be exactly the sea cells, which is checked one latitude band at a time, so a file that fails there has its earlier bands in the store. In both cases the year gets no load record, and readers only read years that have one.
* **A file's version is checked twice before it is loaded.** v4 and v5 share the grid, the cells, the variable and the stamps, and EWDS has served one under the other's name. First, EWDS writes the version on the discharge variable (`GRIB_configuration`, "v4.0" or "v5.0"), and a file labelled as another version is always refused. Second, the file is compared with the other version's store at the ten cells with the largest upstream area, and refused if it equals it at any of them on every day both hold. Where there is nothing to compare with, a rightly labelled file is loaded on its label. A file with no label and nothing to compare with stops the load unless `--skip-version-check` is given. The load record says which version was asked for, with which request, the label, and what the comparison found.
* **The store describes itself.** Its top level carries a title, the source dataset and version, and the licence; the coordinate arrays carry units; the discharge array names its coordinates. `init` adds any of this that is missing to an existing store without touching data.
* **A short last year is not built on.** The product's last year ends before its 1 January stamp and is recorded as incomplete. The year after it is refused until the short year has been requested again and is complete, because the missing days would sit inside the loaded period. A short year is requested again only when asked (`--refresh-incomplete`): each request takes a place in a shared queue.
* **Resumable by ledger.** The request id, the downloaded file and the load record are each written when their step ends. A stopped run is started again with the same years.
* **On the dev blob first.** The v4 store is on dev, and v5 is loaded there too. The pipeline takes `--mode prod`, but whether a prod copy is wanted is not decided here.
* **At most two requests at EWDS at a time**, and three requests per year before the run stops. The key is shared with daily monitoring, and EWDS serves a key one request at a time. The two are counted from the key's own list at EWDS, not from what one run made, so other runs and the other version count too. A request is sent once: the Copernicus client's own retry is turned off, because a repeated submit can leave a request at EWDS that nothing knows about.
* **No request between 09:30 and 16:00 UTC** unless asked for. Monitoring jobs ask the same key for the day's forecast from 10:00 and stop waiting by 16:00 (issue 96).

### Consequences

* Good, because any point's full history is a sub-second read, and every project reads the same record.
* Good, because a reader can hide the layout. One for `ocha-stratus` is in review ([ocha-stratus PR 34](https://github.com/OCHA-DAP/ocha-stratus/pull/34)); it accepts v4 only, and v5 needs to be added to its list of versions once a v5 store exists.
* Good, because v5 reuses everything: the v5 cell index built by this code is identical to v4's, and a v5 yearly file has the same grid, variable and stamps as a v4 one (checked on 2024).
* Bad, because the store needs Zarr format 3 for sharding, which the rest of this repo cannot install yet. See ADR 0005.
* Bad, because a yearly append rewrites one block of shards, so two loads must not run at the same time. The job allows one run.
* Bad, because the backfill uses the shared Copernicus key: about 46 requests of 10 minutes for v5.
* Bad, because the v5 axis has to be extended by hand before 2031.

## Pros and Cons of the Options

### Keep fetching points from EWDS per project

* Good, because nothing is built.
* Bad, because a ten-year request for a small box is refused, every project queues for hours, and copies drift apart.

### Keep only the yearly netCDF files

* Good, because it is a plain copy.
* Bad, because reading one point means opening 46 global files of 2.5 GB.

### Zarr with one chunk per cell spanning all time

* Good, because a point's history is a single read.
* Bad, because adding a year rewrites every chunk in the store.

### Zarr with one array per year

* Good, because years append cleanly and could load in parallel.
* Bad, because every reader has to join 46 arrays, and sharding already makes the single array as cheap to append to.

### Parquet, long or wide

* Good, because the team already reads parquet everywhere.
* Bad, because it is either a table of 17,000 columns or one of billions of rows. Measured on one year, a point's history read 2 MB to 270 MB, against 20 KB from the Zarr array. Parquet suits what is derived from the archive, such as annual maxima and return-period levels.
