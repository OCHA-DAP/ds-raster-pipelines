"""Storage back ends, the command line, and the Databricks job's library list."""

import datetime as dt
import re
import tomllib
from pathlib import Path

import pytest
from tiny_glofas import TEST_VERSION, write_static

from src.glofas import mirror
from src.glofas.storage import AzureStorage, LocalStorage

REPO = Path(__file__).resolve().parents[1]


# ---------------------------------------------------------------- storage
def test_local_storage_mirrors_the_container_layout(tmp_path):
    storage = LocalStorage(tmp_path, "glofas/v5/reanalysis")
    storage.write_bytes("bronze/_jobs.json", b"{}")
    assert (tmp_path / "global/glofas/v5/reanalysis/bronze/_jobs.json").is_file()
    assert storage.size("bronze/_jobs.json") == 2
    assert storage.size("bronze/nothing.nc") is None  # absent, not zero
    assert storage.list_sizes("bronze") == {"_jobs.json": 2}
    assert storage.list_sizes("no-such-folder") == {}


def test_partial_download_never_looks_like_a_file(tmp_path):
    """`run` treats a year's file in bronze as downloaded. A stream that ends
    short of its declared length must leave nothing under that name."""
    storage = LocalStorage(tmp_path, TEST_VERSION.prefix)
    with pytest.raises(OSError, match="read 6 bytes, expected 100"):
        storage.upload_stream("bronze/year.nc", iter([b"abc", b"def"]), length=100)
    assert storage.size("bronze/year.nc") is None
    assert storage.upload_stream("bronze/year.nc", iter([b"abc", b"def"]), 6) == 6
    assert storage.read_bytes("bronze/year.nc") == b"abcdef"


def test_delete_removes_one_file_and_raises_if_it_is_not_there(tmp_path):
    """A refresh removes a year's old load record. Removing nothing must not pass
    for having removed it."""
    storage = LocalStorage(tmp_path, TEST_VERSION.prefix)
    storage.write_bytes("q.zarr/_loaded/2001.json", b"{}")
    storage.write_bytes("q.zarr/_loaded/2002.json", b"{}")
    storage.delete("q.zarr/_loaded/2001.json")
    assert sorted(storage.list_sizes("q.zarr/_loaded")) == ["2002.json"]
    with pytest.raises(FileNotFoundError):
        storage.delete("q.zarr/_loaded/2001.json")


def test_azure_storage_names_the_missing_variable(monkeypatch):
    """Misconfigured must not look like empty: a missing account or token is an
    error that says which variable to set, never an empty listing."""
    for name in ("STORAGE_ACCOUNT_DEV", "DSCI_AZ_BLOB_DEV_SAS"):
        monkeypatch.delenv(name, raising=False)
    with pytest.raises(OSError, match="STORAGE_ACCOUNT_DEV is not set"):
        AzureStorage("dev", TEST_VERSION.prefix)
    monkeypatch.setenv("STORAGE_ACCOUNT_DEV", "account")
    storage = AzureStorage("dev", TEST_VERSION.prefix)
    with pytest.raises(OSError, match="DSCI_AZ_BLOB_DEV_SAS is not set"):
        storage.size("cells.parquet")
    with pytest.raises(ValueError, match="mode must be dev or prod"):
        AzureStorage("local", TEST_VERSION.prefix)


def test_dev_and_prod_use_their_own_account_and_tokens(monkeypatch):
    monkeypatch.setenv("STORAGE_ACCOUNT_DEV", "devaccount")
    monkeypatch.setenv("STORAGE_ACCOUNT_PROD", "prodaccount")
    dev = AzureStorage("dev", TEST_VERSION.prefix)
    prod = AzureStorage("prod", TEST_VERSION.prefix)
    assert (dev.account, dev._read_sas, dev._write_sas) == (
        "devaccount",
        "DSCI_AZ_BLOB_DEV_SAS",
        "DSCI_AZ_BLOB_DEV_SAS_WRITE",
    )
    assert (prod.account, prod._read_sas, prod._write_sas) == (
        "prodaccount",
        "DSCI_AZ_BLOB_PROD_SAS",
        "DSCI_AZ_BLOB_PROD_SAS_WRITE",
    )


# ---------------------------------------------------------------- command line
def test_version_has_no_default():
    """v4 and v5 are different stores with different numbers. Nothing runs
    unless the version is named."""
    with pytest.raises(SystemExit):
        mirror._parser().parse_args(
            ["status", "--start-year", "2000", "--end-year", "2000"]
        )
    with pytest.raises(SystemExit):
        mirror._parser().parse_args(["init"])


def test_run_without_years_fails_at_once():
    """The Databricks job passes its year parameters through, and they default
    to empty. An empty year must stop the run before anything is requested."""
    with pytest.raises(SystemExit):
        mirror._parser().parse_args(
            ["run", "--version", "v5", "--start-year", "", "--end-year", ""]
        )


def test_mode_defaults_to_local():
    args = mirror._parser().parse_args(["init", "--version", "v5"])
    assert args.mode == "local" and args.local_dir == "test_local"


def test_short_last_year_flag_takes_true_or_false_as_text():
    """A Databricks job parameter is text, so the option accepts `true`/`false`
    as well as standing alone."""

    def parse(*extra):
        return (
            mirror._parser()
            .parse_args(
                [
                    "run",
                    "--version",
                    "v5",
                    "--start-year",
                    "2024",
                    "--end-year",
                    "2024",
                    *extra,
                ]
            )
            .allow_short_last_year
        )

    assert parse() is False
    assert parse("--allow-short-last-year") is True
    assert parse("--allow-short-last-year", "true") is True
    assert parse("--allow-short-last-year", "false") is False
    with pytest.raises(SystemExit):
        parse("--allow-short-last-year", "maybe")


def test_requests_are_held_back_in_the_monitoring_hours_unless_told_otherwise():
    """The job starts `run` with no such option, so the default is what protects
    the monitoring jobs on the shared key. Turning it off has to be written out."""
    run = ["run", "--version", "v5", "--start-year", "1980", "--end-year", "1981"]
    default = mirror._parser().parse_args(run).protected_hours
    assert default == (dt.time(9, 30), dt.time(16, 0))
    assert (
        mirror._parser().parse_args(run + ["--protected-hours", "none"]).protected_hours
        is None
    )
    assert mirror._parser().parse_args(
        run + ["--protected-hours", "20:00-21:30"]
    ).protected_hours == (dt.time(20, 0), dt.time(21, 30))
    for bad in ("16:00-09:30", "10-16-18", "morning"):
        with pytest.raises(SystemExit):
            mirror._parser().parse_args(run + ["--protected-hours", bad])


def test_a_refresh_has_to_be_asked_for():
    """A refresh makes a new request on the shared key, so it is off unless the
    command says so. The job passes it as text, like the short-year flag."""
    run = ["run", "--version", "v5", "--start-year", "1980", "--end-year", "1981"]
    parse = mirror._parser().parse_args
    assert parse(run).refresh_incomplete is False
    assert parse(run + ["--refresh-incomplete"]).refresh_incomplete is True
    assert parse(run + ["--refresh-incomplete", "false"]).refresh_incomplete is False
    assert parse(run + ["--refresh-incomplete", "true"]).refresh_incomplete is True


def test_main_runs_a_command_on_local_storage(tmp_path):
    """The path from the command line to a command, end to end, on local disk."""
    assert (
        mirror.main(
            [
                "status",
                "--version",
                "v5",
                "--local-dir",
                str(tmp_path),
                "--start-year",
                "2024",
                "--end-year",
                "2024",
            ]
        )
        == 0
    )
    with pytest.raises(ValueError, match="is after --end-year"):
        mirror.main(
            ["status", "--version", "v5", "--start-year", "2024", "--end-year", "2023"]
        )


# ---------------------------------------------------------------- the job's libraries
def test_run_uses_the_key_it_is_given(monkeypatch, tmp_path):
    """`--key-secret` has to reach the Copernicus client. Left empty, as the job
    passes it by default, it means the shared key."""
    used = []

    class Stop(Exception):
        pass

    def ewds_key(secret=None):
        used.append(secret)
        raise Stop

    monkeypatch.setattr(mirror, "ewds_key", ewds_key)
    storage = LocalStorage(tmp_path, TEST_VERSION.prefix)
    write_static(storage)
    mirror.cmd_static(storage, TEST_VERSION)
    mirror.cmd_init(storage, TEST_VERSION)
    monkeypatch.setitem(mirror.VERSIONS, "vtest", TEST_VERSION)
    run = ["run", "--version", "vtest", "--local-dir", str(tmp_path)]
    run += ["--start-year", "2000", "--end-year", "2000", "--protected-hours", "none"]
    for given, expected in (
        (["--key-secret", "backfill/cdsapi-key"], "backfill/cdsapi-key"),
        (["--key-secret", ""], None),
        ([], None),
    ):
        with pytest.raises(Stop):
            mirror.main(run + given)
        assert used[-1] == expected


def test_job_passes_the_key_and_the_protected_hours_to_the_run():
    """Both are job parameters, so a run on another key can be started from the
    Databricks page without editing the job."""
    bundle = (REPO / "databricks.yml").read_text()
    job = bundle.split("glofas_reanalysis_mirror:", 1)[1]
    for flag, parameter in (
        ("--key-secret", "key_secret"),
        ("--protected-hours", "protected_hours"),
    ):
        assert f"- name: {parameter}" in job
        assert re.search(
            rf'- {flag}\s+- "{{{{job\.parameters\.{parameter}}}}}"', job
        ), flag


def test_job_installs_the_versions_in_the_lock_file():
    """The Databricks job lists its own libraries. They are the versions CI
    tests (uv.lock); this fails when one is bumped without the other."""
    locked = {
        p["name"].lower(): p["version"]
        for p in tomllib.loads((REPO / "uv.lock").read_text())["package"]
    }
    bundle = (REPO / "databricks.yml").read_text()
    block = bundle.split("glofas_libraries", 1)[1].split("timeout_seconds", 1)[0]
    pins = dict(re.findall(r'package: "([A-Za-z0-9_.-]+)==([^"]+)"', block))
    assert set(pins) == {"zarr", "adlfs", "azure-storage-blob", "netCDF4", "cdsapi"}
    for name, version in pins.items():
        assert locked[name.lower()] == version, name
