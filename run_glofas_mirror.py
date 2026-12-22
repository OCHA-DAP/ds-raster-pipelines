"""Entry point for the GloFAS reanalysis mirror.

Kept apart from run_pipeline.py on purpose. The mirror needs zarr 3 and runs in
its own environment (the `glofas` group in pyproject.toml), while
run_pipeline.py is what the scheduled jobs start on zarr 2. Registering GloFAS
there would make those jobs import code their environment cannot load.

    uv run --group glofas python run_glofas_mirror.py --help
"""
import sys

from src.glofas.mirror import main

if __name__ == "__main__":
    # a plain return on success: Databricks runs the file in an IPython shell,
    # where SystemExit(0) fails the task
    rc = main()
    if rc:
        sys.exit(rc)
