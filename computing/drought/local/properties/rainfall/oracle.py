"""Restatements for the rainfall stage, written from the module docstring and the primer, not from the code."""
import datetime as dt
import math

from scipy import stats

from computing.drought.local.properties import reference

CHIRPS_NODATA = -9999.0


def week_days(year, week):
    """The dates of a standard week: week 1 starts 1 January, week 9 ends 4 March (29 Feb included in a leap year), later weeks start 5 March + 7 days,
    and week 52 ends 31 December."""
    first, last = reference.week_table(year)[week - 1]
    return [first + dt.timedelta(days=i) for i in range((last - first).days + 1)]


def weekly_totals(daily, year, last_week=52):
    """{week: total} from daily = {date: value} (NaN where CHIRPS has no data), for weeks 1..last_week; a week with a missing day has no total."""
    totals = {}
    for week in range(1, last_week + 1):
        values = [daily[d] for d in week_days(year, week)]
        totals[week] = math.nan if any(math.isnan(v) for v in values) else float(sum(values))
    return totals


def gamma_fit(totals):
    """alpha, beta, zero share of a list of yearly window totals; alpha and beta are NaN where no fit is possible (fewer than 3 years with rain, a
    missing year, or no spread among the years with rain)."""
    return reference.gamma_fit(totals)


def spi(total, alpha, beta, zero_share):
    """The standardised precipitation index of a window total, by the usual recipe: the probability of the total under the mixed distribution
    (a zero share plus the gamma for the rest), held between 1e-6 and 1 - 1e-6, then the normal quantile."""
    return reference.spi(total, alpha, beta, zero_share)


def stored_percent(value):
    """What the season file keeps of a percent or index x 1: rounded half to even, missing as -32768, held to the 16-bit range."""
    if math.isnan(value):
        return -32768
    return max(-32767, min(32767, round(value)))


def stored_spi(value):
    """SPI is stored times 100."""
    return stored_percent(value * 100) if not math.isnan(value) else -32768


def normal_quantile(p):
    return float(stats.norm.ppf(p))
