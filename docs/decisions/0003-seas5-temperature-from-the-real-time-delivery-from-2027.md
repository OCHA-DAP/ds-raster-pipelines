---
status: proposed
date: 2026-12-23
---

# Take SEAS5 2m temperature from the real-time delivery from the January 2027 issue, and from MARS before

## Context and Problem Statement

ADR 0001 took 2 metre temperature from MARS because the real-time delivery held precipitation only, and left the delivery as an open question. ECMWF's new delivery files, which replace the old ones with the January 2027 issue, hold 2 metre temperature as well: 51 members in K on the 0.4 degree global grid, one file per issue and lead time, on the 5th of the month. MARS only releases a forecast month once it has ended, so an issue taken from MARS is complete seven months after it is issued. Which issues should come from the delivery, and do their members go into the member store, which ADR 0002 kept for MARS files only?

## Considered Options

Source:

* The delivery from the 2027 issues, MARS before
* The delivery for the newest issue, replaced by MARS as MARS releases it
* MARS only, as now

Members of a delivery issue:

* Written to the member store from the delivery files, in the same run as the COGs
* COGs only, with the members filled in from MARS later

## Decision Outcome

Chosen option: "The delivery from the 2027 issues, MARS before", with the members "written to the member store from the delivery files, in the same run as the COGs". Every issue has one source, so a COG and its stored members never mix the two, and ADR 0002's rule that an issue with COGs has its members in the store still holds.

How it works, for a variable with `realtime_start_year` set (2027 for temperature):

* `--update` reads this month's issue from the delivery, all seven lead times. Only the new file names are tried: the old `T8L` files never held temperature.
* `--start-year` and `--end-year` go to the MARS archive, which refuses a range that reaches `realtime_start_year`, before making any request.
* `--backfill` is refused. It looks for issue dates with no COG, so it would not see an issue that MARS has only partly released.
* Each delivery file is one issue and lead time. Its members are written after the check on the file's issue year, and before its COG. The store checks the grid against its own coordinates. For the December 2026 test files, the delivery grid is the prod store's grid exactly.
* Precipitation keeps the routes it had, through `legacy_routing` in its config. Its year-range and `--backfill` paths do not know MARS's release rule, and changing them is not part of this decision.

December 2026 stays with MARS. The delivery's files for that issue are test files, and the switch is made at a year boundary so that `realtime_start_year` alone says where an issue comes from.

This supersedes two earlier statements:

* ADR 0001: MARS as the only source of temperature. It remains the source for 1981 to 2026. The `seas5-t2m/` prefix is unchanged.
* ADR 0002: that delivery files are not written to the store, and that a config taking some years from the delivery is refused a member store. Its reason was that the old files had no year in their name and were overwritten each year. The new names carry the issue date, and a file whose own issue year is not the one requested is refused.

### Consequences

* Good, because a new issue has COGs, members and raster stats on the 5th with all seven lead times, instead of gaining one lead time a month.
* Good, because the delivery's members land in the store on the day, so the store no longer trails the COGs by seven months for new issues.
* Neutral, because the 2026 issues still fill in from MARS until early July 2027, by rerunning the manual backfill job for 2026.
* Neutral, because 2 metre temperature in the delivery has not been compared with MARS yet. Precipitation in the new files is bit-identical to the old ones. The first month both sources hold is December 2026 at lead time 0, which MARS releases on 2 January 2027. A difference there would mean a seam in the series at January 2027.
* Bad, because a delivery issue that is missed for its whole month has no route: `--update` reads the current month only and MARS is refused from 2027. A failed run has to be rerun within the month. The raw files are kept in blob under their dated names, so a route can be added if this happens.
* Bad, because the scheduled task and the manual temperature backfill job both update the single chunk of `t2m_n_members`. They are separate jobs, so nothing stops them overlapping: do not run the backfill while Run SEAS5 is running.
* Bad, because the scheduled job now needs `zarr` for its temperature task.
* Bad, because temperature `--update` does not work in dev. The delivery is global, and the dev store was built from MARS requests for the dev bounding box, so the store refuses the write. It would need a dev store on the global grid.

## Pros and Cons of the Options

### The delivery for the newest issue, replaced by MARS as MARS releases it

* Good, because a missed delivery is repaired by MARS later.
* Bad, because an issue's COGs, members and stats would be rewritten up to seven times, from a second source, after people have used them.
* Bad, because it needs the release rule on the delivery years too, and a record of which source each lead time came from.

### MARS only, as now

* Good, because nothing changes.
* Bad, because the newest issue is always missing, which is the gap ADR 0001 accepted only until the delivery could carry temperature.

### COGs only, with the members filled in from MARS later

* Good, because the scheduled job would not need `zarr` or write to the store.
* Bad, because the store would have a gap for every new issue that nothing reports, and filling it from MARS would break one source per issue.
