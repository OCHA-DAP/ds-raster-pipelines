"""The EWDS wrapper, run through the real Copernicus client with the network faked.

The other tests replace the whole wrapper with a stand-in, so they cannot see
what the client itself does. These do: every HTTP call the client and the
wrapper make ends in `requests.Session.send`, which is replaced here, and the
tests count the calls. Nothing is sent to Copernicus.
"""

import json
import sys
import types
from urllib.parse import parse_qs, urlparse

import pytest
import requests

from src.glofas import ewds
from src.glofas.ewds import Ewds, reanalysis_request, reanalysis_year

EXECUTION = f"/api/retrieve/v1/processes/{ewds.DATASET}/execution"
JOBS = "/api/retrieve/v1/jobs"


class FakeHttp:
    """Answers HTTP calls from a table of (method, path) -> function(request)."""

    def __init__(self):
        self.calls = []
        self.routes = {
            # what the client asks for before it submits anything
            ("GET", "/api/catalogue/v1/messages"): lambda req: (200, {}),
            ("GET", f"/api/retrieve/v1/processes/{ewds.DATASET}"): lambda req: (
                200,
                {},
            ),
        }

    def sent(self, method, path):
        return [c for c in self.calls if c[:2] == (method, path)]

    def send(self, request, **kwargs):
        url = urlparse(request.url)
        self.calls.append((request.method, url.path, parse_qs(url.query)))
        status, body = self.routes[(request.method, url.path)](request)
        response = requests.Response()
        response.status_code = status
        response._content = json.dumps(body).encode()
        response.headers["Content-Type"] = "application/json"
        response.request, response.url = request, request.url
        return response


@pytest.fixture
def http(monkeypatch):
    fake = FakeHttp()
    monkeypatch.setattr(
        requests.Session,
        "send",
        lambda session, request, **kw: fake.send(request, **kw),
    )
    # a client that retried would sleep between tries: fail the test, do not wait
    monkeypatch.setattr("time.sleep", lambda s: pytest.fail("the client waited"))
    return fake


def _accepted(job_id):
    return {
        "jobID": job_id,
        "status": "accepted",
        "processID": ewds.DATASET,
        "type": "process",
        "created": "2026-12-31T00:00:00",
        # the client takes the id from this link, not from jobID
        "links": [
            {"rel": "monitor", "href": f"{ewds.EWDS_URL}/retrieve/v1/jobs/{job_id}"}
        ],
        "metadata": {},
    }


def test_submit_returns_the_id_ewds_gave(http):
    http.routes[("POST", EXECUTION)] = lambda req: (201, _accepted("id-1"))
    assert Ewds("key").submit(reanalysis_request("version_5_0", 1999)) == "id-1"
    assert len(http.sent("POST", EXECUTION)) == 1


@pytest.mark.parametrize("status", [504, 502, 429])
def test_submit_is_sent_once_and_a_failure_raises(http, status):
    """With its defaults the client sends the submit again after a gateway error
    or a timeout, up to 500 times, and returns only the last id. If EWDS had
    accepted the first one, that request would sit in the shared key's queue
    with its id written nowhere. Sent once, the failure is raised and the next
    run looks at what EWDS holds before asking for anything."""
    http.routes[("POST", EXECUTION)] = lambda req: (status, {"detail": "gateway"})
    with pytest.raises(requests.HTTPError):
        Ewds("key").submit(reanalysis_request("version_5_0", 1999))
    assert len(http.sent("POST", EXECUTION)) == 1


def test_submit_is_sent_once_when_the_answer_times_out(http):
    """The case that matters most: EWDS may well have accepted a request whose
    answer never arrived. Sending it again would make a second one."""

    def no_answer(req):
        raise requests.exceptions.ReadTimeout("no answer in 60 s")

    http.routes[("POST", EXECUTION)] = no_answer
    with pytest.raises(requests.exceptions.ReadTimeout):
        Ewds("key").submit(reanalysis_request("version_5_0", 1999))
    assert len(http.sent("POST", EXECUTION)) == 1


def _record(job_id, status, request):
    return {
        "jobID": job_id,
        "status": status,
        "created": "2026-12-31T10:00:00.000000",
        "started": "2026-12-31T10:05:00.000000" if status == "running" else None,
        "metadata": {"request": {"ids": request}},
    }


def test_active_lists_every_page_and_reads_what_each_request_asked_for(http):
    """The run counts the mirror's requests on the key from this list, so a
    request missed on a second page, or one whose content is not read, would be
    one request too many in the queue."""
    mine = reanalysis_request("version_5_0", 1999)
    monitoring = {**mine, "product_type": "intermediate", "area": [5, 41, 1, 46]}
    first = [{"jobID": f"m-{i}", "status": "accepted"} for i in range(100)]
    second = [{"jobID": "mirror-1", "status": "running"}]
    next_link = f"{ewds.EWDS_URL}/retrieve/v1/jobs?cursor=abc"

    def listing(req):
        if "cursor" in parse_qs(urlparse(req.url).query):
            # EWDS gives a next link on the last page too
            return 200, {"jobs": second, "links": [{"rel": "next", "href": next_link}]}
        return 200, {"jobs": first, "links": [{"rel": "next", "href": next_link}]}

    http.routes[("GET", JOBS)] = listing
    for j in first:
        http.routes[("GET", f"{JOBS}/{j['jobID']}")] = lambda req, i=j["jobID"]: (
            200,
            _record(i, "accepted", monitoring),
        )
    http.routes[("GET", f"{JOBS}/mirror-1")] = lambda req: (
        200,
        _record("mirror-1", "running", mine),
    )

    active = Ewds("key").active()

    asked = http.sent("GET", JOBS)
    assert len(asked) == 2  # two pages, and no third after the short one
    assert asked[0][2]["status"] == ["accepted", "running"]
    assert asked[0][2]["processID"] == [ewds.DATASET]
    assert len(active) == 101
    assert active[-1] == {
        "request_id": "mirror-1",
        "status": "running",
        "created": "2026-12-31T10:00:00.000000",
        "started": "2026-12-31T10:05:00.000000",
        "request": mine,
    }
    assert [a["request_id"] for a in active if reanalysis_year(a["request"])] == [
        "mirror-1"
    ]


def test_active_leaves_out_a_request_that_ended_since_the_list_was_made(http):
    http.routes[("GET", JOBS)] = lambda req: (
        200,
        {"jobs": [{"jobID": "a"}, {"jobID": "b"}], "links": []},
    )
    request = reanalysis_request("version_5_0", 1999)
    http.routes[("GET", f"{JOBS}/a")] = lambda req: (
        200,
        _record("a", "successful", request),
    )
    http.routes[("GET", f"{JOBS}/b")] = lambda req: (404, {})
    assert Ewds("key").active() == []


def test_job_is_none_only_when_the_key_cannot_see_it(http):
    http.routes[("GET", f"{JOBS}/gone")] = lambda req: (404, {})
    http.routes[("GET", f"{JOBS}/broken")] = lambda req: (500, {})
    client = Ewds("key")
    assert client.job("gone") is None
    with pytest.raises(requests.HTTPError):  # a server error is not "not there"
        client.job("broken")


def test_dismiss_deletes_the_request_and_raises_if_ewds_refuses(http):
    http.routes[("DELETE", f"{JOBS}/mine")] = lambda req: (200, {})
    http.routes[("DELETE", f"{JOBS}/not-mine")] = lambda req: (403, {})
    client = Ewds("key")
    client.dismiss("mine")
    assert len(http.sent("DELETE", f"{JOBS}/mine")) == 1
    with pytest.raises(requests.HTTPError):
        client.dismiss("not-mine")


def test_result_href_raises_when_there_is_no_result(http):
    href = "https://store.invalid/file.nc"
    http.routes[("GET", f"{JOBS}/done/results")] = lambda req: (
        200,
        {"asset": {"value": {"href": href}}},
    )
    http.routes[("GET", f"{JOBS}/failed/results")] = lambda req: (400, {})
    client = Ewds("key")
    assert client.result_href("done") == href
    with pytest.raises(requests.HTTPError):
        client.result_href("failed")


def test_only_a_whole_year_of_the_whole_globe_is_the_mirrors_request():
    """The key is shared with jobs that ask the same dataset for other things.
    Only an exact match is the mirror's: anything else is someone's request that
    the mirror must neither count nor dismiss."""
    mine = reanalysis_request("version_4_0", 2001)
    assert reanalysis_year(mine) == ("version_4_0", 2001)
    # EWDS may give a single value as a list, or a list in another order
    assert reanalysis_year({**mine, "year": "2001", "month": mine["month"][::-1]}) == (
        "version_4_0",
        2001,
    )
    # and keeps a value as it was sent, which for another client may be a list of one
    assert reanalysis_year(
        {**mine, "system_version": ["version_4_0"], "timespan": ["time_mean"]}
    ) == ("version_4_0", 2001)
    assert reanalysis_year({**mine, "year": ["2001", "2002"]}) is None
    assert reanalysis_year({**mine, "area": [5, 41, 1, 46]}) is None
    assert reanalysis_year({**mine, "product_type": "intermediate"}) is None
    assert reanalysis_year({**mine, "month": ["12"]}) is None
    assert reanalysis_year({"year": ["2001"]}) is None


# ---------------------------------------------------------------- which key
class FakeSecrets:
    def __init__(self, values):
        self.values = values
        self.asked = []

    def get(self, scope, name):
        self.asked.append((scope, name))
        if (scope, name) not in self.values:
            raise RuntimeError(
                f"Secret does not exist with scope: {scope} and key: {name}"
            )
        return self.values[(scope, name)]


def _on_a_cluster(monkeypatch, values):
    """Make `from databricks.sdk.runtime import dbutils` give a stand-in."""
    secrets = FakeSecrets(values)
    runtime = types.ModuleType("databricks.sdk.runtime")
    runtime.dbutils = types.SimpleNamespace(secrets=secrets)
    for name in ("databricks", "databricks.sdk"):
        monkeypatch.setitem(sys.modules, name, types.ModuleType(name))
    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", runtime)
    return secrets


def test_key_from_a_secret_is_used_in_place_of_the_shared_key(monkeypatch):
    monkeypatch.setenv("CDSAPI_KEY", "shared")
    # stored from a clipboard, with the newline that came along
    secrets = _on_a_cluster(monkeypatch, {("backfill", "cdsapi-key"): "own\n"})
    assert ewds.ewds_key("backfill/cdsapi-key") == "own"
    assert secrets.asked == [("backfill", "cdsapi-key")]
    assert ewds.ewds_key() == "shared"


def test_missing_secret_never_falls_back_to_the_shared_key(monkeypatch):
    """A run given its own key was meant to stay out of the shared key's queue.
    If the secret is gone, misnamed or empty, using the shared key in silence
    would put days of requests in front of the monitoring jobs."""
    monkeypatch.setenv("CDSAPI_KEY", "shared")
    _on_a_cluster(monkeypatch, {("backfill", "empty"): " \n"})
    with pytest.raises(RuntimeError, match="Secret does not exist"):
        ewds.ewds_key("backfill/cdsapi-key")
    with pytest.raises(OSError, match="is empty"):
        ewds.ewds_key("backfill/empty")
    for bad in ("backfill", "/name", "backfill/", "a/b/c"):
        with pytest.raises(ValueError, match="scope/name"):
            ewds.ewds_key(bad)


def test_secret_off_a_cluster_is_an_error(monkeypatch):
    """On a laptop there is no Databricks secret store to read."""
    monkeypatch.setenv("CDSAPI_KEY", "shared")
    monkeypatch.setitem(sys.modules, "databricks.sdk.runtime", None)
    with pytest.raises(OSError, match="only be read on a Databricks cluster"):
        ewds.ewds_key("backfill/cdsapi-key")
