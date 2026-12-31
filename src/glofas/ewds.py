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


def secret_key(ref: str) -> str:
    """A Copernicus key kept as a Databricks secret, given as 'scope/name'.

    For a run that must not use the team's shared key. The secret is read when the run
    starts, on the cluster. Anything that stops it being read is an error: falling back
    to the shared key would put the run's requests in the queue it was meant to stay
    out of.
    """
    scope, _, name = ref.partition("/")
    if not scope or not name or "/" in name:
        raise ValueError(f"expected a secret as scope/name, got {ref!r}")
    try:
        from databricks.sdk.runtime import dbutils
    except ImportError as e:
        raise OSError(
            f"the key secret {ref!r} is a Databricks secret and can only be read on a "
            "Databricks cluster"
        ) from e
    # a key pasted into the secret often carries a newline
    key = dbutils.secrets.get(scope, name).strip()
    if not key:
        raise OSError(f"the Databricks secret {ref!r} is empty")
    return key


def ewds_key(secret: str | None = None) -> str:
    """The Copernicus key.

    With `secret` ('scope/name'), that Databricks secret and nothing else. Without it,
    the team's shared key: CDSAPI_KEY in the environment (Databricks jobs), else
    ~/.cdsapirc.
    """
    if secret:
        return secret_key(secret)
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


def same_request(a: dict, b: dict) -> bool:
    """Whether two requests ask for the same thing: a single value and a list of
    that one value are the same, and the order of a list does not matter."""

    def norm(request: dict) -> dict:
        return {
            k: sorted(str(x) for x in v) if isinstance(v, (list, tuple)) else [str(v)]
            for k, v in request.items()
        }

    return norm(a) == norm(b)


def reanalysis_year(request: dict) -> tuple[str, int] | None:
    """(system_version, year) when `request` is exactly one the mirror makes, else None.

    The key is shared: other jobs ask the same dataset for other things (a few
    days over one basin), and those are not the mirror's.
    """

    def one(value):
        """EWDS keeps a value as it was sent: alone, or as a list of one."""
        if isinstance(value, (list, tuple)):
            if len(value) != 1:
                raise ValueError("not a single value")
            return value[0]
        return value

    try:
        system_version = one(request["system_version"])
        year = int(one(request["year"]))
    except (KeyError, TypeError, ValueError):
        return None
    if not isinstance(system_version, str):
        return None
    if not same_request(request, reanalysis_request(system_version, year)):
        return None
    return system_version, year


REFORECAST = "cems-glofas-reforecast"
DISCHARGE = "average_river_discharge_in_the_last_24_hours"
CATALOGUE_URL = f"{EWDS_URL}/catalogue/v1/collections"


def fetch_constraints(dataset: str) -> list[dict]:
    """What EWDS says it holds for a dataset: the constraints behind its download form.

    A list of blocks, each a set of values that can be asked for together.
    """
    r = requests.get(f"{CATALOGUE_URL}/{dataset}", timeout=60)
    r.raise_for_status()
    links = [
        x["href"] for x in r.json().get("links", []) if x.get("rel") == "constraints"
    ]
    if len(links) != 1:
        raise ValueError(
            f"{dataset}: expected one constraints link in the EWDS catalogue, found "
            f"{len(links)}"
        )
    r = requests.get(links[0], timeout=120)
    r.raise_for_status()
    return r.json()


def reforecast_blocks(
    constraints: list[dict], system_version: str, reference_year: int
) -> dict[str, dict]:
    """The reforecast start dates EWDS holds for one version and reference year.

    Returns {"MM-DD": block}. EWDS lists some dates twice; two blocks for a date must say
    the same thing, or it is not clear what a request for that date would return.
    """
    out: dict[str, dict] = {}
    for b in constraints:
        if (
            system_version not in b.get("system_version", [])
            or DISCHARGE not in b.get("variable", [])
            or str(reference_year) not in b.get("year", [])
        ):
            continue
        for month in b["month"]:
            for day in b["day"]:
                start = f"{month}-{day}"
                if start in out and out[start] != b:
                    raise ValueError(
                        f"EWDS lists {reference_year}-{start} of {system_version} twice, "
                        "with different contents"
                    )
                out[start] = b
    return out


def reforecast_request(
    block: dict, system_version: str, reference_year: int, start: str, lead_days
) -> dict:
    """One start date of the reforecast for the whole globe: the 20 past years EWDS
    holds for it, the control run and the perturbed members, the lead times given.

    Built from the block EWDS publishes for the date, so it asks only for what is there.
    """
    month, day = start.split("-")
    return {
        "system_version": [system_version],
        "variable": [DISCHARGE],
        "timespan": ["time_mean"],
        "product_type": ["control_reforecast", "ensemble_perturbed_reforecast"],
        "year": [str(reference_year)],
        "month": [month],
        "day": [day],
        "hyear": sorted(block["hyear"]),
        "hmonth": sorted(block["hmonth"]),
        "hday": sorted(block["hday"]),
        "leadtime_hour": [str(24 * d) for d in lead_days],
        "data_format": "netcdf",
        "download_format": "unarchived",
    }


class Ewds:
    """Submit, poll, list, collect and dismiss EWDS requests with one key, on one dataset."""

    def __init__(self, key: str, dataset: str = DATASET):
        import cdsapi

        self.dataset = dataset
        self._headers = {"PRIVATE-TOKEN": key}
        # retry_max=1: with its default the client sends the submit again after a
        # timeout or a gateway error and returns only the last id, so a request that
        # EWDS did accept would sit in the key's queue with nobody knowing its id.
        # Sent once, a failed submit raises, and the next run finds what EWDS holds
        # by listing the key's requests (see `active`).
        self._client = cdsapi.Client(
            url=EWDS_URL,
            key=key,
            wait_until_complete=False,
            quiet=True,
            retry_max=1,
        )

    def submit(self, request: dict) -> str:
        """Queue a request and return its id without waiting for it. Sent once."""
        return self._client.retrieve(self.dataset, request).request_id

    def job(self, request_id: str, with_request: bool = False) -> dict | None:
        """The request's record, or None when this key cannot see that id.

        With `with_request` the record also holds what was asked for, under
        metadata.request.ids.
        """
        r = requests.get(
            f"{EWDS_URL}/retrieve/v1/jobs/{request_id}",
            params={"request": "true"} if with_request else None,
            headers=self._headers,
            timeout=60,
        )
        if r.status_code in (403, 404):
            return None
        r.raise_for_status()
        return r.json()

    def active(self) -> list[dict]:
        """Every request of this key on the dataset that is queued or running.

        Each is {request_id, status, created, started, request}. The list EWDS
        gives does not say what a request asked for, so each one is fetched.
        """
        page = 100
        url: str | None = f"{EWDS_URL}/retrieve/v1/jobs"
        params: dict | None = {
            "processID": self.dataset,
            "status": ["accepted", "running"],
            "limit": page,
        }
        listed: list[dict] = []
        while url:
            r = requests.get(url, params=params, headers=self._headers, timeout=60)
            r.raise_for_status()
            body = r.json()
            jobs = body.get("jobs", [])
            listed.extend(jobs)
            # EWDS gives a next link on the last page too: a short page is the end
            nxt = [x["href"] for x in body.get("links", []) if x.get("rel") == "next"]
            url = nxt[0] if nxt and len(jobs) == page else None
            params = None  # the next link carries them
        out = []
        for j in listed:
            full = self.job(j["jobID"], with_request=True)
            if full is None or full.get("status") not in ("accepted", "running"):
                continue  # ended, or was dismissed, since the list was made
            out.append(
                {
                    "request_id": full["jobID"],
                    "status": full["status"],
                    "created": full.get("created"),
                    "started": full.get("started"),
                    "request": full["metadata"]["request"]["ids"],
                }
            )
        return out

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
