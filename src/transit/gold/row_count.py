"""The row-count flag: a day's visit count against earlier same-weekday days."""

from dataclasses import dataclass
from datetime import date, timedelta
from statistics import median

from transit.holidays import is_holiday

WINDOW_DAYS = 56
MAX_BASELINE_DAYS = 4
MIN_BASELINE_DAYS = 2


@dataclass(frozen=True)
class CountCheck:
    status: str  # normal, unusual, holiday or not_enough_history
    baseline_visits: float | None
    baseline_days: int


def count_check(visits: int, day: date, history: list[tuple[date, int]]) -> CountCheck:
    if is_holiday(day) is True:
        return CountCheck("holiday", None, 0)

    earliest = day - timedelta(days=WINDOW_DAYS)
    usable = sorted(
        (
            (d, n)
            for d, n in history
            if earliest <= d < day
            and d.weekday() == day.weekday()
            and is_holiday(d) is not True
        ),
        reverse=True,
    )[:MAX_BASELINE_DAYS]

    if len(usable) < MIN_BASELINE_DAYS:
        return CountCheck("not_enough_history", None, len(usable))

    baseline = median(n for _, n in usable)
    # Integer-exact: more than 20% away. Exactly 20% is normal.
    unusual = abs(visits - baseline) * 5 > baseline
    return CountCheck("unusual" if unusual else "normal", float(baseline), len(usable))
