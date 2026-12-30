---
status: proposed
date: 2026-12-01
---

# Backfill SEAS5 2m temperature from MARS, stored outside the `seas5/` prefix

> **Partly superseded by [ADR 0003](0003-seas5-temperature-from-the-real-time-delivery-from-2027.md).** Issues from January 2027 come from the real-time delivery. MARS remains the source for 1981 to 2026, and the `seas5-t2m/` prefix is unchanged.

## Context and Problem Statement

The SEAS5 pipeline only produces precipitation. Its history (1981-2023) came from the ECMWF MARS archive and its real-time issues come from a monthly ECMWF delivery that contains precipitation only. We want 2 metre temperature on the same 0.4 degree grid, for drought work: the team's drought-indicator analysis found growing-season temperature closely tied to harvest outcomes and flagged a test of seasonal temperature forecasts as worth doing. That use needs monthly mean temperature, so the monthly means of daily maximum and minimum temperature that MARS also holds are left out. Where should it come from, and where should it be stored?

Two facts constrain the answer:

* MARS holds 2 metre temperature back to 1981, but only releases a forecast month once the month it covers ended more than 24 hours ago. A seven-month forecast is therefore only complete in MARS about seven months after it is issued.
* Readers that stack SEAS5 COGs select every blob under `seas5/` with "processed" in its name and a matching date, without looking at the variable.

## Considered Options

Source:

* MARS backfill now, real-time delivery decided separately
* Wait for the real-time delivery to include temperature
* Copernicus Climate Data Store
* ECMWF open data or a third-party mirror

Storage:

* A separate top-level prefix, `seas5-t2m/`
* Alongside precipitation under `seas5/monthly/processed/`
* A sub-folder under `seas5/`

## Decision Outcome

Chosen option: "MARS backfill now, real-time delivery decided separately", stored under "a separate top-level prefix, `seas5-t2m/`", as ensemble-mean COGs in degrees Celsius named `t2m_em_i{YYYY-MM-DD}_lt{n}.tif`.

MARS is the only source with the full history at 0.4 degrees and we already have access, so the backfill does not have to wait for anything. Requests include only the forecast months MARS has released, and the run reports the ones held back so a later rerun can fill them.

### Consequences

* Good, because the history is available without changing the delivery, and the grid matches the precipitation COGs.
* Good, because no existing reader of `seas5/` sees a new file.
* Bad, because the most recent issues are incomplete until their later lead-times are released; the job has to be rerun to top them up.
* Bad, because temperature is not current: whether to add it to the real-time delivery is still open, and until then the latest issue is always missing.
* Bad, because readers need to be taught the new prefix before they can load temperature.

## Pros and Cons of the Options

### MARS backfill now, real-time delivery decided separately

* Good, because 2 metre temperature is in the same stream, at the same resolution, back to 1981.
* Good, because it reuses the existing MARS code path and credentials.
* Bad, because of the release rule above: recent issues arrive one lead-time per month.

### Wait for the real-time delivery to include temperature

* Good, because it would be current on the 5th of each month with all seven lead-times.
* Bad, because a delivery has no history: it only starts from the month it is changed.
* Bad, because changing it depends on ECMWF and has lead time.

### Copernicus Climate Data Store

* Good, because it is free, self-serve and includes 2 metre temperature back to 1981.
* Bad, because it is 1 degree, on a grid that does not align with the 0.4 degree COGs.

### ECMWF open data or a third-party mirror

* Bad, because neither carries seasonal monthly means: the free feed and its mirrors hold the medium-range forecast only.

### A separate top-level prefix, `seas5-t2m/`

* Good, because existing readers cannot pick the files up by accident.
* Bad, because it departs from one prefix per dataset.

### Alongside precipitation under `seas5/monthly/processed/`

* Good, because it matches the existing layout.
* Bad, because readers that list by prefix and date would stack temperature with precipitation, silently.
* Bad, because the pipeline's coverage check counts every COG in the folder.

### A sub-folder under `seas5/`

* Bad, because it has the same problem: the prefix and the word "processed" still match.
