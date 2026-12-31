"""Entry point for the GloFAS reforecast mirror: see src/glofas/reforecast.py.

Kept apart from run_pipeline.py for the same reason as run_glofas_mirror.py: it
needs zarr 3 and runs in the `glofas` uv environment.

    uv run --group glofas python run_glofas_reforecast.py --help
"""
import sys

from src.glofas.reforecast import main

if __name__ == "__main__":
    # a plain return on success: Databricks runs the file in an IPython shell,
    # where SystemExit(0) fails the task
    rc = main()
    if rc:
        sys.exit(rc)
