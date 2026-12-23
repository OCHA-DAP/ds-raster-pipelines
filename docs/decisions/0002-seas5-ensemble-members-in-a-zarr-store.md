---
status: accepted
date: 2026-12-04
---

# Keep SEAS5 ensemble members in a Zarr store, written during the backfill

> **Amended by [ADR 0003](0003-seas5-temperature-from-the-real-time-delivery-from-2027.md).** Members are now also written from ECMWF's new delivery files, which carry the issue date in their name. The statements below that delivery files are not written to the store, and that a config taking some years from the delivery is refused a member store, no longer hold.

## Context and Problem Statement

The SEAS5 pipeline publishes one COG per issue and lead time holding the ensemble mean. The members themselves (25 before 2017, 51 after) only exist in the raw GRIBs, which are global files nobody can read a country out of without downloading them whole. Work that needs the spread of the forecast, such as tercile probabilities, has no usable source (issue #73). Where should the members be kept, and when should they be written?

The temperature backfill (ADR 0001) decodes every member of every issue to take the mean, so it is the cheapest moment to keep them.

## Considered Options

* One Zarr store beside the COGs, written in the same run as the COGs
* One Zarr store, built later from the raw GRIBs in blob
* One COG per member
* Keep only the raw GRIBs

## Decision Outcome

Chosen option: "One Zarr store beside the COGs, written in the same run as the COGs". The members are already decoded in memory at that point, the COGs and raw GRIBs are still written exactly as before, and nothing is deleted, so the store can be rebuilt from the GRIBs if this layout turns out wrong.

Layout, at `raster/seas5-members/monthly/seas5_members.zarr`:

* Per variable: `<name>[issued, leadtime, member, y, x]`, `<name>_mean[issued, leadtime, y, x]` and `<name>_n_members[issued, leadtime]`.
* Values are float32 in the unit of the GRIB (K for temperature), with no packing, so the store is a lossless copy. Unit conversion happens on read.
* One chunk holds one issue and lead time, all members, and one of 4 x 4 spatial tiles. A country read fetches one or two tiles per field (2 to 4 MB) and not the globe (28 MB).
* Compression is zstd with a bit shuffle. In a test on global fields the store was 69% of the size of the GRIBs. Without the shuffle, temperature came out larger than the GRIB.
* `<name>_n_members` is written last and is the completeness record. A 25-member year, a lead time MARS has not released and a write that failed half way are all NaN in the data. The record tells them apart: 0 means not written.
* The `issued` axis is fixed from 1981 to 2035. Issues not written store nothing. An issue outside the range fails the run.
* Zarr format 2, because the pinned `xarray==2024.3.0` does not support format 3.
* The mean array is the same array the COG is made from, before unit conversion. It makes a mean read about 50 times smaller than reading every member.

Temperature members are written by the temperature backfill. Precipitation members are written by a separate job that makes no COGs, so the existing precipitation COGs are never rewritten. It takes every year from MARS: the yearly GRIBs already in blob for 1981 to 2023, and new requests after that. Delivery files are not written to the store, because they carry no year in their name and are overwritten each year. The cost is that an issue is only complete in the store once MARS has released all its forecast months, about seven months after it is issued. A config that still takes some years from the delivery is refused a member store.

### Consequences

* Good, because members become readable by area, lead time and issue with xarray, without touching a GRIB.
* Good, because the stored mean is checked to be value-for-value the COG, which is the condition for ever deleting raw GRIBs.
* Neutral, because that check applies only where the COG was made from MARS. Precipitation COGs from 2024 on were made from delivery files while the stored mean comes from MARS, so a difference there is not a fault in the store.
* Bad, because the backfill job now needs `zarr` and holds a whole issue in memory (2.3 GB peak for 51 global members, against 1.6 GB without the store).
* Bad, because each issue is about 220 small objects, written one request at a time. Measured on the prod 2025 run, a global 51-member issue takes about 16 s to write, COGs and store together.
* Bad, because only one process may write at a time: every write updates the single chunk of the completeness record. The job allows one concurrent run.
* Bad, because the fixed `issued` axis has to be extended by hand before 2036.

## Pros and Cons of the Options

### One Zarr store, built later from the raw GRIBs in blob

* Good, because the backfill job stays as small as it is.
* Bad, because about 98 GB of GRIB is downloaded and decoded a second time.
* Bad, because it is the same writer either way, so nothing is saved by waiting once the layout is tested.

### One COG per member

* Good, because existing readers of COGs work unchanged.
* Bad, because it is about 120,000 files per variable, and reading one country across the archive costs a request per file. Listing-based readers of the existing prefixes would also need to learn to skip them.

### Keep only the raw GRIBs

* Good, because nothing new is built.
* Bad, because a GRIB cannot be read by area: every use of the members downloads global files.
* Bad, because the delivery files carry no year in their name and are overwritten each year, so recent members are lost from blob unless something else keeps them.
