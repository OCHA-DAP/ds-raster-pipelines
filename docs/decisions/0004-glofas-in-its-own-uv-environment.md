---
status: proposed
date: 2026-12-22
---

# Run the GloFAS mirror in this repo, in its own uv environment

## Context and Problem Statement

The GloFAS mirror (ADR 0003) is a Zarr format 3 store, because it needs sharding. This repo pins `zarr==2.18.7`, because `xarray==2024.3.0` does not support format 3, and the SEAS5 member store is written with the format 2 API. With zarr 3 installed, 14 of the repo's tests fail on that API. The mirror is a raster pipeline with a Databricks job and Copernicus downloads like the others here, so this repo is where a teammate would look for it. How does it live here without disturbing the pipelines that run every day?

## Considered Options

* A separate uv environment for GloFAS inside this repo
* Move the whole repo to current packages and Zarr 3 now
* A repository of its own
* Leave the code in the benchmarking repo

## Decision Outcome

Chosen option: "A separate uv environment for GloFAS inside this repo", because it puts the pipeline where it belongs without changing what any existing job installs.

* `pyproject.toml` declares no dependencies for the project and one dependency group, `glofas`. `uv.lock` pins it. `requirements.txt` is untouched and is still what the other pipelines and their CI job install.
* The mirror has its own entry point, `run_glofas_mirror.py`. It is not registered in `run_pipeline.py`, which the scheduled jobs start on zarr 2: they would fail to import it.
* Its tests are in `tests_glofas/`, run by a second CI job under uv. The existing CI job still runs `tests/` from `requirements.txt`.
* Its Databricks job lists its own libraries, at the versions in `uv.lock`. A test fails if the two drift apart.

This is meant as a first step. Moving the rest of the repo to uv and current packages is a separate change, to be made when a failed scheduled job can be dealt with the same day.

### Consequences

* Good, because the existing pipelines install exactly what they did before. Checked: with `pyproject.toml` present, the pinned environment passes its 102 tests and `run_pipeline.py` starts.
* Good, because the repo gets a working uv setup to extend later.
* Bad, because the repo has two environments and two ways to run a pipeline until the rest moves over.
* Bad, because a bare `pytest` in the pinned environment collects `tests_glofas/` and fails on import. Each environment runs its own folder.

## Pros and Cons of the Options

### Move the whole repo to current packages and Zarr 3 now

* Good, because there is one environment.
* Bad, because it changes what four scheduled jobs install and needs the member store's writer ported to the Zarr 3 API, in the same change as a new pipeline.

### A repository of its own

* Good, because nothing is shared.
* Bad, because the bundle, the cluster policy setup, CI and the contributing guide would be copied for one pipeline, and there would be a second place to look for raster pipelines.

### Leave the code in the benchmarking repo

* Good, because it is already there.
* Bad, because that repo is a research project that will end, and the mirror is infrastructure other projects read.
