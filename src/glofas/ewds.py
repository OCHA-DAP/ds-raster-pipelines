"""The Copernicus Early Warning Data Store (EWDS), as the GloFAS mirror uses it.

EWDS runs one request at a time per key and queues the rest, so a request that
is never collected still holds up everything behind it on the same key. The
mirror therefore keeps every request id in a ledger and never waits inside the
client: it submits, then polls.
"""

from __future__ import annotations

import os

import requests

EWDS_URL = "https://ewds.climate.copernicus.eu/api"
DATASET = "cems-glofas-historical"


def ewds_key() -> str:
    """The Copernicus key: CDSAPI_KEY in the environment (Databricks jobs), else ~/.cdsapirc."""
    if os.environ.get("CDSAPI_KEY"):
        return os.environ["CDSAPI_KEY"]
    rc = os.path.expanduser("~/.cdsapirc")
    if not os.path.exists(rc):
        raise FileNotFoundError(
            "neither CDSAPI_KEY nor ~/.cdsapirc: a Copernicus key is needed for EWDS"
        )
    with open(rc) as f:
        entries = dict(line.strip().split(": ", 1) for line in f if ": " in line)
    if "key" not in entries:
        raise KeyError("~/.cdsapirc has no 'key: ' line")
    return entries["key"]


def reanalysis_request(system_version: str, year: int) -> dict:
    """One year of the consolidated reanalysis for the whole globe.

    No area: the request cost counts days, not area, and the whole globe for one
    year is the largest request EWDS accepts.
    """
    return {
        "system_version": system_version,
        "hydrological_model": "lisflood",
        "product_type": "consolidated",
        "variable": "average_river_discharge_in_the_last_24_hours",
        "timespan": "time_mean",
        "year": [str(year)],
        "month": [f"{m:02d}" for m in range(1, 13)],
        "day": [f"{d:02d}" for d in range(1, 32)],
        "data_format": "netcdf",
        "download_format": "unarchived",
    }


class Ewds:
    """Submit, poll, collect and dismiss EWDS requests with one key."""

    def __init__(self, key: str):
        import cdsapi

        self._headers = {"PRIVATE-TOKEN": key}
        self._client = cdsapi.Client(
            url=EWDS_URL, key=key, wait_until_complete=False, quiet=True
        )

    def submit(self, request: dict) -> str:
        """Queue a request and return its id without waiting for it."""
        return self._client.retrieve(DATASET, request).request_id

    def job(self, request_id: str) -> dict | None:
        """The request's record, or None when this key cannot see that id."""
        r = requests.get(
            f"{EWDS_URL}/retrieve/v1/jobs/{request_id}",
            headers=self._headers,
            timeout=60,
        )
        if r.status_code in (403, 404):
            return None
        r.raise_for_status()
        return r.json()

    def result_href(self, request_id: str) -> str:
        """The download link of a successful request."""
        r = requests.get(
            f"{EWDS_URL}/retrieve/v1/jobs/{request_id}/results",
            headers=self._headers,
            timeout=60,
        )
        r.raise_for_status()
        return r.json()["asset"]["value"]["href"]

    def dismiss(self, request_id: str) -> None:
        """Take a request out of the queue, so it stops holding up the key."""
        r = requests.delete(
            f"{EWDS_URL}/retrieve/v1/jobs/{request_id}",
            headers=self._headers,
            timeout=60,
        )
        r.raise_for_status()
