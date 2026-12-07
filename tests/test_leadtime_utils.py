from datetime import datetime, timezone

import pytest

from src.utils.leadtime_utils import (
    leadtime_months,
    retrievable_forecast_months,
    to_fc_month,
    to_fc_year,
    to_leadtime,
)


@pytest.mark.parametrize(
    "pub_month, fc_month, expected",
    [
        (1, 3, 2),
        (12, 1, 1),
        (6, 6, 0),
        (1, 12, 11),
        (7, 2, 7),
    ],
)
def test_to_leadtime(pub_month, fc_month, expected):
    assert to_leadtime(pub_month, fc_month) == expected


@pytest.mark.parametrize(
    "start_month, leadtime, expected",
    [
        (1, 3, [1, 2, 3]),
        (12, 3, [12, 1, 2]),
        (6, 12, [6, 7, 8, 9, 10, 11, 12, 1, 2, 3, 4, 5]),
        (1, 1, [1]),
        (7, 6, [7, 8, 9, 10, 11, 12]),
    ],
)
def test_leadtime_months(start_month, leadtime, expected):
    assert leadtime_months(start_month, leadtime) == expected


@pytest.mark.parametrize(
    "pub_month, leadtime, expected",
    [
        (1, 0, 1),
        (12, 1, 1),
        (6, 6, 12),
        (1, 12, 1),
        (7, 8, 3),
    ],
)
def test_to_fc_month(pub_month, leadtime, expected):
    assert to_fc_month(pub_month, leadtime) == expected


@pytest.mark.parametrize(
    "pub_month, pub_year, leadtime, expected",
    [
        (1, 2020, 0, 2020),
        (12, 2020, 1, 2021),
        (6, 2020, 6, 2020),
        (1, 2020, 12, 2021),
        (7, 2020, 18, 2022),
    ],
)
def test_to_fc_year(pub_month, pub_year, leadtime, expected):
    assert to_fc_year(pub_month, pub_year, leadtime) == expected


# The first four cases are what MARS actually did on 2026-12-01 at about 20:00 UTC
@pytest.mark.parametrize(
    "issued_year, issued_month, fc_month, now, expected",
    [
        # April issue, month 7 covers October: retrieved
        (2026, 4, 7, datetime(2026, 12, 1, 20, tzinfo=timezone.utc), True),
        # October issue, month 1 covers October: access granted
        (2026, 10, 1, datetime(2026, 12, 1, 20, tzinfo=timezone.utc), True),
        # November issue, month 1 covers November, which ended under 24 hours
        # earlier: refused
        (2026, 11, 1, datetime(2026, 12, 1, 20, tzinfo=timezone.utc), False),
        # June issue, month 7 covers December, still in progress: refused
        (2026, 6, 7, datetime(2026, 12, 1, 20, tzinfo=timezone.utc), False),
        # The 24 hour boundary after the covered month ends
        (2026, 11, 1, datetime(2026, 12, 2, 0, tzinfo=timezone.utc), False),
        (2026, 11, 1, datetime(2026, 12, 2, 0, 1, tzinfo=timezone.utc), True),
        # Covered month falls in the year after the issue year
        (2025, 12, 2, datetime(2026, 2, 2, 12, tzinfo=timezone.utc), True),
        (2025, 12, 3, datetime(2026, 2, 2, 12, tzinfo=timezone.utc), False),
    ],
)
def test_retrievable_forecast_months(
    issued_year, issued_month, fc_month, now, expected
):
    retrievable = retrievable_forecast_months(issued_year, issued_month, now)
    assert (fc_month in retrievable) == expected


def test_retrievable_forecast_months_is_a_leading_run():
    # Forecast months are released in order, so the result is always 1..k
    now = datetime(2026, 12, 1, 20, tzinfo=timezone.utc)
    assert retrievable_forecast_months(2026, 5, now) == [1, 2, 3, 4, 5, 6]
    assert retrievable_forecast_months(2026, 4, now) == [1, 2, 3, 4, 5, 6, 7]
    assert retrievable_forecast_months(2026, 12, now) == []
