from datetime import datetime, timedelta, timezone


def to_leadtime(pub_month, fc_month):
    """
    Given an input publication month and forecast month,
    gives the number of months leadtime between publication and forecast.

    Parameters:
        pub_month (int): Month the forecast was published
        fc_month (int): Month the forecast applies to

    Returns:
        (int): Number of months leadtime between start and end
    """
    if fc_month < pub_month:
        fc_month += 12
    return fc_month - pub_month


def leadtime_months(start_month, leadtime):
    """
    Given an input starting month and leadtime,
    gives a list of all months across the leadtime.

    Parameters:
        start_month (int): Starting month
        leadtime (int): Number of months leadtime

    Returns:
        (list): List of all months across the leadtime
    """
    return [(start_month + i - 1) % 12 + 1 for i in range(leadtime)]


def to_fc_month(pub_month, leadtime):
    """
    Given an input publication month and leadtime,
    gives the forecast month. Note that leadtimes index from 0,
    so an input `pub_month` of 1 and leadtime of 0 (for example)
    will return 1.

    Parameters:
        pub_month (int): Month the forecast was published
        leadtime (int): Number of months leadtime

    Returns:
        (int): Month the forecast applies to
    """
    return (pub_month + leadtime - 1) % 12 + 1


def to_fc_year(pub_month, pub_year, leadtime):
    """
    Given an input publication month, publication year,
    and leadtime, gives the forecast year.

    Parameters:
        pub_month (int): Month the forecast was published
        pub_year (int): Year the forecast was published
        leadtime (int): Number of months leadtime

    Returns:
        (int): Year the forecast applies to
    """
    years_to_add = (pub_month + leadtime - 1) // 12
    return pub_year + years_to_add


def retrievable_forecast_months(issued_year, issued_month, now, n_months=7):
    """
    Given the month a seasonal forecast was issued, gives the forecast months
    that the ECMWF MARS archive will release at the time `now`.

    MARS restricts access to "valid" data: a field can only be retrieved once
    its verification time is more than 24 hours in the past. A monthly mean
    verifies at the end of the calendar month it covers, so forecast month 1
    (the issue month itself) is released a day after that month ends, forecast
    month 2 a month later, and so on. See
    https://confluence.ecmwf.int/display/UDOC/MARS+access+restrictions

    Parameters:
        issued_year (int): Year the forecast was issued
        issued_month (int): Month the forecast was issued
        now (datetime): Timezone-aware time to evaluate the restriction at
        n_months (int): Number of forecast months in the forecast

    Returns:
        (list): Forecast months (indexed from 1) that can be retrieved
    """
    retrievable = []
    for fc_month in range(1, n_months + 1):
        # Months from January of the issue year to the month after the one covered
        months_ahead = issued_month - 1 + fc_month
        verification_time = datetime(
            issued_year + months_ahead // 12,
            months_ahead % 12 + 1,
            1,
            tzinfo=timezone.utc,
        )
        if now > verification_time + timedelta(hours=24):
            retrievable.append(fc_month)
    return retrievable
