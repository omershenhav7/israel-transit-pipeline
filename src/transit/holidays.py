"""Israeli holiday list used by dim_date and the row-count flag. No pyspark."""
import csv
from datetime import date
from functools import lru_cache
from pathlib import Path

COVERED_TO = date(2028, 12, 31)

_CSV = Path(__file__).parent / "data" / "holidays.csv"


@lru_cache(maxsize=1)
def _load() -> dict[date, str]:
    with _CSV.open(encoding="utf-8", newline="") as f:
        return {
            date.fromisoformat(r["holiday_date"]): r["holiday_name"]
            for r in csv.DictReader(f)
        }


def holidays() -> dict[date, str]:
    return dict(_load())


def is_holiday(d: date) -> bool | None:
    """True/False within the covered range, None after it."""
    if d > COVERED_TO:
        return None
    return d in _load()
